use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use forkstep_core::{
    encode_blob, encode_event, encrypt_payload, from_cbor, redact_payload_bytes,
    to_canonical_cbor, EventKind, EventMetrics, EventPayload, ForkParent, ForkstepError, Result,
    RunHead, RunStatus, StepEvent,
};
use forkstep_store::TapeStore;
use futures::future::BoxFuture;
use futures::lock::Mutex;
use serde::{de::DeserializeOwned, Serialize};

use crate::clock::{Clock, SystemClock};
use crate::config::{
    ForkHandle, ForkOptions, GcReport, PruneReport, RetentionPolicy, RunnerConfig, StepOptions,
    StepSelector, DEFAULT_BLOB_GC_MIN_AGE_MS,
};
use crate::session::{resolve_ancestry_events, FailDecision, RunSession, StepDecision};
use crate::trace::{RunTrace, TraceStep};

/// High-level durable execution & time-travel replay runner.
#[derive(Clone)]
pub struct Runner<S: TapeStore> {
    store: Arc<S>,
    clock: Arc<dyn Clock>,
    config: RunnerConfig,
}

impl<S: TapeStore + 'static> Runner<S> {
    pub fn new(store: S, config: RunnerConfig) -> Self {
        Self {
            store: Arc::new(store),
            #[cfg(not(target_arch = "wasm32"))]
            clock: Arc::new(SystemClock),
            #[cfg(target_arch = "wasm32")]
            clock: Arc::new(SystemClock::default()),
            config,
        }
    }

    pub fn with_arc(store: Arc<S>, config: RunnerConfig) -> Self {
        Self {
            store,
            #[cfg(not(target_arch = "wasm32"))]
            clock: Arc::new(SystemClock),
            #[cfg(target_arch = "wasm32")]
            clock: Arc::new(SystemClock::default()),
            config,
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn store(&self) -> Arc<S> {
        Arc::clone(&self.store)
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    pub fn config(&self) -> &RunnerConfig {
        &self.config
    }

    /// Start a raw `RunSession` for cross-language bindings (NAPI, WASM, FFI, Python, Go).
    pub async fn start_session(&self, run_id: &str) -> Result<RunSession<S>> {
        RunSession::start(
            Arc::clone(&self.store),
            Arc::clone(&self.clock),
            self.config.clone(),
            run_id,
        )
        .await
    }

    /// Starts or resumes `run_id`, replaying completed steps and executing remaining ones.
    pub async fn run<F, Fut, T>(&self, run_id: &str, workflow_fn: F) -> Result<T>
    where
        F: FnOnce(WorkflowContext<S>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let session = self.start_session(run_id).await?;
        let ctx = WorkflowContext {
            session: Arc::new(Mutex::new(session)),
        };

        #[cfg(not(target_arch = "wasm32"))]
        let heartbeat = {
            let sess_arc = Arc::clone(&ctx.session);
            let interval_ms = (self.config.lease_ttl_ms.max(150) / 3).max(50) as u64;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(interval_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await; // skip immediate first tick
                loop {
                    ticker.tick().await;
                    let mut sess = sess_arc.lock().await;
                    if sess.renew_lease().await.is_err() {
                        break;
                    }
                }
            })
        };

        let result = workflow_fn(ctx.clone()).await;

        #[cfg(not(target_arch = "wasm32"))]
        heartbeat.abort();

        let mut sess = ctx.session.lock().await;
        match &result {
            Ok(_) => {
                sess.finish_ok().await?;
            }
            Err(ForkstepError::RunSuspended { .. }) => {
                // Lease was already released and status set to Suspended.
            }
            Err(err) => {
                let _ = sess.finish_err(err.code(), &err.to_string()).await;
            }
        }
        result
    }

    /// Alias for `run` when waking a suspended run from a Cron, Queue, or webhook.
    pub async fn resume<F, Fut, T>(&self, run_id: &str, workflow_fn: F) -> Result<T>
    where
        F: FnOnce(WorkflowContext<S>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.run(run_id, workflow_fn).await
    }

    /// Create an O(1) zero-copy branched run starting right before `opts.from_step`.
    pub async fn fork(&self, source_run_id: &str, opts: ForkOptions) -> Result<ForkHandle> {
        let (_src_head, _src_etag, _links, all_events) =
            resolve_ancestry_events(&*self.store, source_run_id).await?;

        let target_event = match &opts.from_step {
            StepSelector::Seq(seq) => all_events
                .iter()
                .find(|re| re.event.seq == *seq)
                .ok_or_else(|| {
                    ForkstepError::NotFound(format!(
                        "sequence {seq} not found in run `{source_run_id}`"
                    ))
                })?,
            StepSelector::Name(name) => all_events
                .iter()
                .find(|re| {
                    re.event.kind == EventKind::StepCompleted
                        && (re.event.step_key == *name
                            || re.event.step_key.starts_with(&format!("{name}#")))
                })
                .ok_or_else(|| {
                    ForkstepError::NotFound(format!(
                        "step `{name}` not found in run `{source_run_id}`"
                    ))
                })?,
        };

        let fork_seq = target_event.event.seq.saturating_sub(1);
        let parent_run_id = target_event.source_run_id.clone();
        let from_step_key = target_event.event.step_key.clone();

        let now = self.clock.now_ms();
        let mut head = RunHead::new(&opts.new_run_id, now);
        head.status = RunStatus::Running;
        head.parent = Some(ForkParent {
            run_id: parent_run_id.clone(),
            fork_seq,
        });

        for (step_key, raw_cbor) in opts.overrides {
            let payload = if raw_cbor.len() > self.config.inline_threshold_bytes {
                let (hash, comp) = encode_blob(&raw_cbor)?;
                self.store
                    .put_blob(&hash, raw_cbor.len() as u64, comp)
                    .await?;
                EventPayload::BlobRef {
                    hash,
                    raw_len: raw_cbor.len() as u64,
                }
            } else {
                EventPayload::InlineCbor { bytes: raw_cbor }
            };
            head.overrides.insert(step_key, payload);
        }

        self.store.put_head_cas(&head, None).await?;

        Ok(ForkHandle {
            source_run_id: parent_run_id,
            new_run_id: opts.new_run_id,
            fork_seq,
            from_step: from_step_key,
        })
    }

    /// Deliver an external signal payload (e.g., approval or webhook) to a run.
    pub async fn signal<T: Serialize>(
        &self,
        run_id: &str,
        signal_name: &str,
        payload: &T,
    ) -> Result<()> {
        let raw_cbor = to_canonical_cbor(payload)?;
        self.signal_raw_cbor(run_id, signal_name, raw_cbor).await
    }

    /// Deliver raw canonical CBOR signal payload to a run.
    pub async fn signal_raw_cbor(
        &self,
        run_id: &str,
        signal_name: &str,
        raw_cbor: Vec<u8>,
    ) -> Result<()> {
        let (mut head, etag) = self
            .store
            .get_head(run_id)
            .await?
            .ok_or_else(|| ForkstepError::NotFound(format!("run `{run_id}` not found")))?;

        let now = self.clock.now_ms();
        let next_seq = match &head.parent {
            Some(p) if head.latest_seq == 0 => p.fork_seq + 1,
            _ => head.latest_seq + 1,
        };
        let step_key = format!("__signal:{signal_name}");

        let mut processed = if let Some(policy) = &self.config.redaction {
            redact_payload_bytes(&raw_cbor, policy)
        } else {
            raw_cbor
        };
        if let Some(kr) = &self.config.encryption {
            processed = encrypt_payload(kr, run_id, &step_key, &processed, next_seq)?;
        }

        let payload = if processed.len() > self.config.inline_threshold_bytes {
            let (hash, comp) = encode_blob(&processed)?;
            self.store
                .put_blob(&hash, processed.len() as u64, comp)
                .await?;
            EventPayload::BlobRef {
                hash,
                raw_len: processed.len() as u64,
            }
        } else {
            EventPayload::InlineCbor { bytes: processed }
        };

        let ev = StepEvent {
            seq: next_seq,
            step_key,
            kind: EventKind::SignalReceived,
            attempt: 1,
            started_at_ms: now,
            finished_at_ms: now,
            input_hash: None,
            payload: Some(payload),
            error: None,
            wake_at_ms: None,
            signal_name: Some(signal_name.to_string()),
            metrics: EventMetrics::default(),
        };

        let encoded = encode_event(&ev, self.config.compress_events)?;
        self.store.append_event(run_id, next_seq, encoded).await?;

        let should_wake = head.status == RunStatus::Suspended;
        if should_wake {
            if let Some(prev) = head.wake_at_ms {
                let _ = self.store.delete_wake_entry(prev, run_id).await;
            }
            head.wake_at_ms = Some(now);
        }
        head.latest_seq = next_seq;
        head.updated_at_ms = now;
        self.store.put_head_cas(&head, Some(&etag)).await?;
        if should_wake {
            self.store.put_wake_entry(now, run_id).await?;
        }
        Ok(())
    }

    /// List suspended/signaled runs due to wake at or before current clock time.
    pub async fn list_due_runs(&self, limit: usize) -> Result<Vec<String>> {
        self.store.list_due_runs(self.clock.now_ms(), limit).await
    }

    /// Cancel a run, append `run_cancelled`, release any active lease, and clear wake entries.
    pub async fn cancel(&self, run_id: &str, reason: Option<&str>) -> Result<()> {
        let (mut head, etag) = self
            .store
            .get_head(run_id)
            .await?
            .ok_or_else(|| ForkstepError::NotFound(format!("run `{run_id}` not found")))?;
        if head.status == RunStatus::Cancelled {
            return Ok(());
        }
        let now = self.clock.now_ms();
        let next_seq = match &head.parent {
            Some(p) if head.latest_seq == 0 => p.fork_seq + 1,
            _ => head.latest_seq + 1,
        };
        let ev = StepEvent {
            seq: next_seq,
            step_key: "__run_cancelled".to_string(),
            kind: EventKind::RunCancelled,
            attempt: 1,
            started_at_ms: now,
            finished_at_ms: now,
            input_hash: None,
            payload: None,
            error: reason.map(|msg| forkstep_core::StepErrorRecord {
                error_code: "ERR_RUN_CANCELLED".into(),
                message: msg.to_string(),
                retryable: false,
            }),
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        let encoded = encode_event(&ev, self.config.compress_events)?;
        self.store.append_event(run_id, next_seq, encoded).await?;
        if let Some(w) = head.wake_at_ms.take() {
            let _ = self.store.delete_wake_entry(w, run_id).await;
        }
        head.status = RunStatus::Cancelled;
        head.lease = None;
        head.latest_seq = next_seq;
        head.updated_at_ms = now;
        self.store.put_head_cas(&head, Some(&etag)).await?;
        Ok(())
    }

    /// Delete a run permanently. Refuses to delete a parent run referenced by forks unless `force` is true.
    pub async fn delete(&self, run_id: &str, force: bool) -> Result<()> {
        if self.store.get_head(run_id).await?.is_none() {
            return Err(ForkstepError::NotFound(format!("run `{run_id}` not found")));
        }
        if !force {
            for other in self.store.list_runs().await? {
                if other == run_id {
                    continue;
                }
                if let Some((h, _)) = self.store.get_head(&other).await? {
                    if h.parent.as_ref().map(|p| p.run_id.as_str()) == Some(run_id) {
                        return Err(ForkstepError::InvalidArgument(format!(
                            "cannot delete run `{run_id}` because forked child `{other}` depends on it (pass force=true to override)"
                        )));
                    }
                }
            }
        }
        self.store.delete_run(run_id).await
    }

    /// Prune expired terminal runs in safe leaf-first order so live fork ancestry is preserved.
    pub async fn prune_runs(&self, policy: RetentionPolicy) -> Result<PruneReport> {
        let cutoff = self.clock.now_ms() - policy.older_than_ms;
        let run_ids = self.store.list_runs().await?;
        let mut heads: BTreeMap<String, RunHead> = BTreeMap::new();
        for rid in &run_ids {
            if let Some((h, _)) = self.store.get_head(rid).await? {
                heads.insert(rid.clone(), h);
            }
        }

        let mut report = PruneReport {
            scanned_runs: heads.len(),
            ..Default::default()
        };

        // Iterate until no more expired leaf runs can be deleted
        loop {
            let parents: HashSet<String> = heads
                .values()
                .filter_map(|h| h.parent.as_ref().map(|p| p.run_id.clone()))
                .collect();
            let candidates: Vec<String> = heads
                .iter()
                .filter(|(rid, h)| {
                    policy.statuses.contains(&h.status)
                        && h.updated_at_ms <= cutoff
                        && !parents.contains(*rid)
                })
                .map(|(rid, _)| rid.clone())
                .collect();
            if candidates.is_empty() {
                break;
            }
            for rid in candidates {
                self.store.delete_run(&rid).await?;
                heads.remove(&rid);
                report.deleted_runs.push(rid);
            }
        }

        let remaining_parents: HashSet<String> = heads
            .values()
            .filter_map(|h| h.parent.as_ref().map(|p| p.run_id.clone()))
            .collect();
        for (rid, h) in &heads {
            if policy.statuses.contains(&h.status)
                && h.updated_at_ms <= cutoff
                && remaining_parents.contains(rid)
            {
                report.skipped_with_children.push(rid.clone());
            }
        }
        Ok(report)
    }

    /// Defer a failing due suspended run forward in the wake index so it cannot starve other due runs.
    pub(crate) async fn defer_due_wake(&self, run_id: &str, backoff_ms: i64) -> Result<()> {
        let Some((mut head, etag)) = self.store.get_head(run_id).await? else {
            return Ok(());
        };
        if head.status != RunStatus::Suspended {
            if let Some(w) = head.wake_at_ms {
                let _ = self.store.delete_wake_entry(w, run_id).await;
            }
            return Ok(());
        }
        let now = self.clock.now_ms();
        let prev_wake = head.wake_at_ms;
        if let Some(w) = prev_wake {
            if w > now {
                return Ok(());
            }
        }
        let next_wake = now.saturating_add(backoff_ms.max(1));
        head.wake_at_ms = Some(next_wake);
        head.updated_at_ms = now;
        self.store.put_head_cas(&head, Some(&etag)).await?;
        if let Some(w) = prev_wake {
            let _ = self.store.delete_wake_entry(w, run_id).await;
        }
        self.store.put_wake_entry(next_wake, run_id).await?;
        Ok(())
    }

    /// Garbage-collect unreferenced blobs using the default safety grace period (`DEFAULT_BLOB_GC_MIN_AGE_MS`).
    /// Aborts immediately without deleting anything if any event fails to decode.
    pub async fn gc_blobs(&self) -> Result<GcReport> {
        self.gc_blobs_with_grace(DEFAULT_BLOB_GC_MIN_AGE_MS).await
    }

    /// Garbage-collect unreferenced blobs across all surviving runs and fork overrides.
    ///
    /// Safety guarantees:
    /// 1. Snapshots candidate blobs (`list_blobs_with_timestamps`) **before** scanning runs, so
    ///    blobs uploaded concurrently after the scan starts are never candidates for deletion.
    /// 2. Propagates any event decode error immediately (`ERR_CORRUPT_TAPE`) and aborts with zero deletions.
    /// 3. When `min_age_ms > 0`, skips any blob whose age is `< min_age_ms` or whose creation
    ///    timestamp is unknown (`None`), protecting in-flight `put_blob` -> `append_event` writes.
    pub async fn gc_blobs_with_grace(&self, min_age_ms: i64) -> Result<GcReport> {
        let gc_start_ms = self.clock.now_ms();
        let all_blobs = self.store.list_blobs_with_timestamps().await?;

        let mut referenced: HashSet<String> = HashSet::new();
        for rid in self.store.list_runs().await? {
            if let Some((head, _)) = self.store.get_head(&rid).await? {
                for ov in head.overrides.values() {
                    if let EventPayload::BlobRef { hash, .. } = ov {
                        referenced.insert(hash.clone());
                    }
                }
            }
            for raw in self.store.load_events(&rid, None).await? {
                let ev = forkstep_core::decode_event(&raw)?;
                if let Some(EventPayload::BlobRef { hash, .. }) = ev.payload {
                    referenced.insert(hash);
                }
            }
        }

        let mut report = GcReport {
            scanned_blobs: all_blobs.len(),
            ..Default::default()
        };
        for (hash, created_at_ms) in all_blobs {
            if referenced.contains(&hash) {
                report.retained_blobs += 1;
                continue;
            }
            if min_age_ms > 0 {
                let is_too_recent = match created_at_ms {
                    Some(ts) => gc_start_ms.saturating_sub(ts) < min_age_ms,
                    None => true,
                };
                if is_too_recent {
                    report.skipped_recent_blobs += 1;
                    continue;
                }
            }
            self.store.delete_blob(&hash).await?;
            report.deleted_blobs.push(hash);
        }
        Ok(report)
    }

    /// Return the full DAG ancestry, step timeline, durations, and custom metrics for `run_id`.
    pub async fn inspect(&self, run_id: &str) -> Result<RunTrace> {
        let (head, _etag, ancestry, resolved) =
            resolve_ancestry_events(&*self.store, run_id).await?;

        let mut total_duration_ms = 0u64;
        let mut steps = Vec::with_capacity(resolved.len());
        for re in resolved {
            let ev = re.event;
            total_duration_ms = total_duration_ms.saturating_add(ev.metrics.duration_ms);
            let (payload_kind, payload_bytes) = match &ev.payload {
                Some(EventPayload::InlineCbor { bytes }) => {
                    (Some("inline_cbor".to_string()), Some(bytes.len() as u64))
                }
                Some(EventPayload::BlobRef { raw_len, .. }) => {
                    (Some("blob_ref".to_string()), Some(*raw_len))
                }
                None => (None, None),
            };
            let (error_code, error_message) = match &ev.error {
                Some(err) => (Some(err.error_code.clone()), Some(err.message.clone())),
                None => (None, None),
            };
            steps.push(TraceStep {
                source_run_id: re.source_run_id,
                seq: ev.seq,
                step_key: ev.step_key,
                kind: ev.kind,
                attempt: ev.attempt,
                started_at_ms: ev.started_at_ms,
                finished_at_ms: ev.finished_at_ms,
                duration_ms: ev.metrics.duration_ms,
                payload_kind,
                payload_bytes,
                error_code,
                error_message,
                signal_name: ev.signal_name,
                wake_at_ms: ev.wake_at_ms,
                metrics: ev.metrics.custom,
            });
        }

        Ok(RunTrace {
            run_id: head.run_id,
            status: head.status,
            latest_seq: head.latest_seq,
            ancestry,
            steps,
            total_duration_ms,
            created_at_ms: head.created_at_ms,
            updated_at_ms: head.updated_at_ms,
        })
    }

    pub async fn list_runs(&self) -> Result<Vec<String>> {
        self.store.list_runs().await
    }
}

/// Execution context passed into durable workflow functions.
pub struct WorkflowContext<S: TapeStore> {
    session: Arc<Mutex<RunSession<S>>>,
}

impl<S: TapeStore> Clone for WorkflowContext<S> {
    fn clone(&self) -> Self {
        Self {
            session: Arc::clone(&self.session),
        }
    }
}

impl<S: TapeStore + 'static> WorkflowContext<S> {
    /// Execute and record a durable step, or return its recorded value immediately on replay.
    pub async fn step<F, Fut, T>(&self, name: &str, f: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
        T: Serialize + DeserializeOwned,
    {
        self.step_with_options(name, StepOptions::default(), f).await
    }

    /// Execute and record a durable step with custom retry options.
    pub async fn step_with_options<F, Fut, T>(
        &self,
        name: &str,
        opts: StepOptions,
        mut f: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
        T: Serialize + DeserializeOwned,
    {
        let decision = {
            let mut sess = self.session.lock().await;
            sess.begin_step(name).await?
        };

        let (step_key, seq) = match decision {
            StepDecision::Replay { payload_cbor, .. } => {
                return from_cbor::<T>(&payload_cbor);
            }
            StepDecision::Execute { step_key, seq } => (step_key, seq),
        };

        let mut attempt = 1u32;
        loop {
            let started_at_ms = {
                let sess = self.session.lock().await;
                sess.clock().now_ms()
            };

            let outcome = f().await;
            match outcome {
                Ok(value) => {
                    let raw_cbor = to_canonical_cbor(&value)?;
                    let mut sess = self.session.lock().await;
                    let effective_cbor = sess
                        .complete_step(&step_key, seq, raw_cbor, started_at_ms, attempt, None)
                        .await?;
                    if sess.has_redaction() {
                        return from_cbor::<T>(&effective_cbor);
                    }
                    return Ok(value);
                }
                Err(err) => {
                    let retryable = !matches!(
                        err,
                        ForkstepError::NonDeterminism { .. }
                            | ForkstepError::CorruptTape(_)
                            | ForkstepError::InvalidArgument(_)
                    );
                    let decision = {
                        let mut sess = self.session.lock().await;
                        sess.fail_step(
                            &step_key,
                            err.code(),
                            &err.to_string(),
                            retryable,
                            attempt,
                            started_at_ms,
                            opts.retry.as_ref(),
                        )
                        .await?
                    };
                    match decision {
                        FailDecision::Retry { delay_ms } => {
                            #[cfg(not(target_arch = "wasm32"))]
                            if delay_ms > 0 {
                                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                            }
                            #[cfg(target_arch = "wasm32")]
                            let _ = delay_ms;
                            attempt += 1;
                        }
                        FailDecision::Exhausted { error } => {
                            return Err(error);
                        }
                    }
                }
            }
        }
    }

    /// Durable timer that suspends cleanly on serverless runtimes until wake time.
    pub async fn sleep(&self, name: &str, duration_ms: u64) -> Result<()> {
        let mut sess = self.session.lock().await;
        sess.sleep(name, duration_ms).await
    }

    /// Pause run until `runner.signal(runId, name, payload)` is delivered.
    pub async fn wait_for_signal<T: DeserializeOwned>(
        &self,
        name: &str,
        timeout_ms: Option<u64>,
    ) -> Result<T> {
        let bytes = {
            let mut sess = self.session.lock().await;
            sess.wait_for_signal(name, timeout_ms).await?
        };
        from_cbor(&bytes)
    }

    /// Deterministic recorded timestamp safe for replay.
    pub async fn now(&self) -> Result<i64> {
        let mut sess = self.session.lock().await;
        sess.now().await
    }

    /// Deterministic recorded UUIDv7 safe for replay.
    pub async fn uuid(&self) -> Result<String> {
        let mut sess = self.session.lock().await;
        sess.uuid().await
    }

    /// Attach custom telemetry metric (e.g., tokens, cost, latency) to the active/next step.
    pub async fn record_metric(&self, key: impl Into<String>, value: f64) {
        let mut sess = self.session.lock().await;
        sess.record_metric(key, value);
    }

    /// Convenience helper for setting multiple metrics at once.
    pub async fn record_metrics(&self, metrics: BTreeMap<String, f64>) {
        let mut sess = self.session.lock().await;
        for (k, v) in metrics {
            sess.record_metric(k, v);
        }
    }

    /// Safe workflow versioning helper (`ctx.version(change_id, min_supported, max_supported)`).
    pub async fn version(
        &self,
        change_id: &str,
        min_supported: u32,
        max_supported: u32,
    ) -> Result<u32> {
        let mut sess = self.session.lock().await;
        sess.version(change_id, min_supported, max_supported).await
    }

    /// Execute named branches concurrently and replay them order-independently on recovery.
    pub async fn parallel<T>(
        &self,
        group_name: &str,
        branches: Vec<(&str, BoxFuture<'_, Result<T>>)>,
    ) -> Result<BTreeMap<String, T>>
    where
        T: Serialize + DeserializeOwned + Send,
    {
        let group_key = {
            let mut sess = self.session.lock().await;
            sess.begin_parallel_group(group_name)
        };

        let mut tasks = Vec::with_capacity(branches.len());
        for (branch_name, fut) in branches {
            let bname = branch_name.to_string();
            let gkey = group_key.clone();
            let sess_arc = Arc::clone(&self.session);
            tasks.push(async move {
                let decision = {
                    let mut sess = sess_arc.lock().await;
                    sess.begin_parallel_branch(&gkey, &bname).await?
                };
                match decision {
                    StepDecision::Replay { payload_cbor, .. } => {
                        let val: T = from_cbor(&payload_cbor)?;
                        Ok::<(String, T), ForkstepError>((bname, val))
                    }
                    StepDecision::Execute { step_key, seq } => {
                        let started_at_ms = {
                            let sess = sess_arc.lock().await;
                            sess.clock().now_ms()
                        };
                        let val = fut.await?;
                        let raw_cbor = to_canonical_cbor(&val)?;
                        let mut sess = sess_arc.lock().await;
                        let effective_cbor = sess
                            .complete_step(&step_key, seq, raw_cbor, started_at_ms, 1, None)
                            .await?;
                        if sess.has_redaction() {
                            let redacted: T = from_cbor(&effective_cbor)?;
                            Ok((bname, redacted))
                        } else {
                            Ok((bname, val))
                        }
                    }
                }
            });
        }

        let results = futures::future::join_all(tasks).await;
        {
            let mut sess = self.session.lock().await;
            sess.finish_parallel_group(&group_key);
        }

        let mut out = BTreeMap::new();
        for res in results {
            let (name, val) = res?;
            out.insert(name, val);
        }
        Ok(out)
    }
}
