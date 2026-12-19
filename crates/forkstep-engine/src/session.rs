use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use forkstep_core::{
    decode_blob, decode_event, encode_blob, encode_event, from_cbor, to_canonical_cbor,
    EventKind, EventMetrics, EventPayload, ForkstepError, Result, RunHead, RunLease, RunStatus,
    StepErrorRecord, StepEvent,
};
use forkstep_store::TapeStore;

use crate::clock::{generate_uuidv7, Clock};
use crate::config::{ReplayMode, ResolvedOverride, RetryPolicy, RunnerConfig};
use crate::trace::AncestryLink;

/// Result of `RunSession::begin_step`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepDecision {
    Replay {
        step_key: String,
        payload_cbor: Vec<u8>,
    },
    Execute {
        step_key: String,
        seq: u64,
    },
}

/// Result of `RunSession::fail_step`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailDecision {
    Retry { delay_ms: u64 },
    Exhausted { error: ForkstepError },
}

/// Resolved ancestor+self event paired with the originating run ID.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedEvent {
    pub source_run_id: String,
    pub event: StepEvent,
}

/// Walk the fork ancestry DAG recursively from `root -> ... -> parent -> run_id`
/// with cycle detection and load effective event history up to each `fork_seq`.
pub(crate) async fn resolve_ancestry_events<S: TapeStore>(
    store: &S,
    run_id: &str,
) -> Result<(RunHead, String, Vec<AncestryLink>, Vec<ResolvedEvent>)> {
    let mut visited = HashSet::new();
    let mut chain: Vec<(RunHead, String, Option<u64>)> = Vec::new();
    let mut cur_id = run_id.to_string();
    let mut cur_max_seq: Option<u64> = None;

    loop {
        if !visited.insert(cur_id.clone()) {
            return Err(ForkstepError::CorruptTape(format!(
                "cycle detected in fork ancestry at run `{cur_id}`"
            )));
        }
        let Some((head, etag)) = store.get_head(&cur_id).await? else {
            return Err(ForkstepError::NotFound(format!("run `{cur_id}` not found")));
        };
        let next_parent = head.parent.clone();
        chain.push((head, etag, cur_max_seq));
        match next_parent {
            Some(parent) => {
                cur_id = parent.run_id;
                cur_max_seq = Some(parent.fork_seq);
            }
            None => break,
        }
    }

    chain.reverse(); // root -> ... -> target run

    let mut links = Vec::with_capacity(chain.len());
    let mut all_events = Vec::new();
    let chain_len = chain.len();

    for (idx, (head, _etag, max_seq)) in chain.iter().enumerate() {
        let raw_events = store.load_events(&head.run_id, *max_seq).await?;
        let mut decoded_count = 0usize;
        for raw in raw_events {
            let ev = decode_event(&raw)?;
            all_events.push(ResolvedEvent {
                source_run_id: head.run_id.clone(),
                event: ev,
            });
            decoded_count += 1;
        }
        links.push(AncestryLink {
            run_id: head.run_id.clone(),
            fork_seq: if idx + 1 == chain_len { None } else { *max_seq },
            event_count: decoded_count,
        });
    }

    let (target_head, target_etag, _) = chain.pop().unwrap();
    Ok((target_head, target_etag, links, all_events))
}

fn is_cursor_event(kind: EventKind) -> bool {
    matches!(
        kind,
        EventKind::StepCompleted
            | EventKind::SleepScheduled
            | EventKind::ClockRead
            | EventKind::RngSeed
            | EventKind::SignalWaiting
    )
}

/// Stateful deterministic replay and execution session for a single leased run.
/// Directly drives the Rust `WorkflowContext`, NAPI-RS, WASM, Python, and Go bindings.
pub struct RunSession<S: TapeStore> {
    store: Arc<S>,
    clock: Arc<dyn Clock>,
    config: RunnerConfig,
    head: RunHead,
    etag: String,
    next_seq: u64,
    replay_history: Vec<StepEvent>,
    cursor: usize,
    step_occurrences: BTreeMap<String, u64>,
    signal_queues: BTreeMap<String, VecDeque<Vec<u8>>>,
    overrides: BTreeMap<String, ResolvedOverride>,
    pending_metrics: BTreeMap<String, f64>,
    released: bool,
}

impl<S: TapeStore> RunSession<S> {
    /// Start or resume `run_id`, resolving fork ancestry DAG and acquiring an exclusive CAS lease.
    pub async fn start(
        store: Arc<S>,
        clock: Arc<dyn Clock>,
        config: RunnerConfig,
        run_id: &str,
    ) -> Result<Self> {
        let now = clock.now_ms();
        let (mut head, etag, resolved_events) = match store.get_head(run_id).await? {
            Some((existing, _)) => {
                // Check existing unexpired lease before resolving full history
                if let Some(lease) = &existing.lease {
                    if lease.owner_id != config.worker_id && lease.expires_at_ms > now {
                        return Err(ForkstepError::LeaseHeld {
                            run_id: run_id.to_string(),
                            owner: lease.owner_id.clone(),
                        });
                    }
                }
                let (h, e, _links, evs) = resolve_ancestry_events(&*store, run_id).await?;
                (h, e, evs)
            }
            None => {
                let mut h = RunHead::new(run_id, now);
                h.lease = Some(RunLease {
                    owner_id: config.worker_id.clone(),
                    expires_at_ms: now + config.lease_ttl_ms,
                });
                let e = store.put_head_cas(&h, None).await?;
                return Ok(Self {
                    store,
                    clock,
                    config,
                    head: h,
                    etag: e,
                    next_seq: 1,
                    replay_history: Vec::new(),
                    cursor: 0,
                    step_occurrences: BTreeMap::new(),
                    signal_queues: BTreeMap::new(),
                    overrides: BTreeMap::new(),
                    pending_metrics: BTreeMap::new(),
                    released: false,
                });
            }
        };

        // Acquire/renew lease via CAS
        head.status = RunStatus::Running;
        head.lease = Some(RunLease {
            owner_id: config.worker_id.clone(),
            expires_at_ms: now + config.lease_ttl_ms,
        });
        head.updated_at_ms = now;
        let new_etag = store.put_head_cas(&head, Some(&etag)).await?;

        let mut replay_history = Vec::new();
        let mut signal_queues: BTreeMap<String, VecDeque<Vec<u8>>> = BTreeMap::new();
        let mut own_completed_keys = HashSet::new();
        let mut own_max_seq = head.latest_seq;

        for re in resolved_events {
            if re.source_run_id == run_id {
                own_max_seq = own_max_seq.max(re.event.seq);
                if re.event.kind == EventKind::StepCompleted {
                    own_completed_keys.insert(re.event.step_key.clone());
                }
            }
            if re.event.kind == EventKind::SignalReceived {
                if let Some(sig_name) = &re.event.signal_name {
                    if let Some(payload) = &re.event.payload {
                        let bytes = load_payload_bytes(&*store, payload).await?;
                        signal_queues
                            .entry(sig_name.clone())
                            .or_default()
                            .push_back(bytes);
                    }
                }
            } else if is_cursor_event(re.event.kind) {
                replay_history.push(re.event);
            }
        }

        // Only apply overrides that haven't already been committed on this forked run's own tape.
        let mut overrides = BTreeMap::new();
        for (k, v) in &head.overrides {
            if !own_completed_keys.contains(k) {
                overrides.insert(k.clone(), ResolvedOverride { payload: v.clone() });
            }
        }

        let start_seq = own_max_seq + 1;
        // Ensure forked runs never collide with parent sequence numbers if they share visual seq,
        // while keeping own tape strictly monotonic starting at parent.fork_seq + 1.
        let next_seq = match &head.parent {
            Some(p) if own_max_seq == 0 => p.fork_seq + 1,
            _ => start_seq,
        };

        Ok(Self {
            store,
            clock,
            config,
            head,
            etag: new_etag,
            next_seq,
            replay_history,
            cursor: 0,
            step_occurrences: BTreeMap::new(),
            signal_queues,
            overrides,
            pending_metrics: BTreeMap::new(),
            released: false,
        })
    }

    pub fn run_id(&self) -> &str {
        &self.head.run_id
    }

    pub fn default_retry(&self) -> &RetryPolicy {
        &self.config.default_retry
    }

    pub fn clock(&self) -> &dyn Clock {
        &*self.clock
    }

    pub fn record_metric(&mut self, key: impl Into<String>, value: f64) {
        self.pending_metrics.insert(key.into(), value);
    }

    fn next_step_key(&mut self, name: &str) -> String {
        let occ = self.step_occurrences.entry(name.to_string()).or_insert(0);
        let key = format!("{name}#{occ}");
        *occ += 1;
        key
    }

    fn take_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    async fn persist_event(&mut self, event: &StepEvent) -> Result<()> {
        let encoded = encode_event(event, self.config.compress_events)?;
        self.store
            .append_event(&self.head.run_id, event.seq, encoded)
            .await?;
        let now = self.clock.now_ms();
        self.head.latest_seq = self.head.latest_seq.max(event.seq);
        self.head.updated_at_ms = now;
        if let Some(lease) = &mut self.head.lease {
            lease.expires_at_ms = now + self.config.lease_ttl_ms;
        }
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        Ok(())
    }

    async fn store_payload(&self, raw_cbor: Vec<u8>) -> Result<EventPayload> {
        if raw_cbor.len() > self.config.inline_threshold_bytes {
            let (hash, compressed) = encode_blob(&raw_cbor)?;
            let raw_len = raw_cbor.len() as u64;
            self.store.put_blob(&hash, raw_len, compressed).await?;
            Ok(EventPayload::BlobRef { hash, raw_len })
        } else {
            Ok(EventPayload::InlineCbor { bytes: raw_cbor })
        }
    }

    /// Check whether `name` hits the replay tape, a fork override, or must execute live.
    pub async fn begin_step(&mut self, name: &str) -> Result<StepDecision> {
        let step_key = self.next_step_key(name);

        // Fork override injection takes priority over history when not yet committed on this branch
        if let Some(ov) = self.overrides.remove(&step_key) {
            let raw_bytes = load_payload_bytes(&*self.store, &ov.payload).await?;
            let now = self.clock.now_ms();
            let seq = self.take_seq();
            let ev = StepEvent {
                seq,
                step_key: step_key.clone(),
                kind: EventKind::StepCompleted,
                attempt: 1,
                started_at_ms: now,
                finished_at_ms: now,
                input_hash: Some("override".to_string()),
                payload: Some(ov.payload),
                error: None,
                wake_at_ms: None,
                signal_name: None,
                metrics: EventMetrics {
                    duration_ms: 0,
                    custom: std::mem::take(&mut self.pending_metrics),
                },
            };
            self.persist_event(&ev).await?;
            // Also skip matching entry in parent replay history if present
            if self.cursor < self.replay_history.len()
                && self.replay_history[self.cursor].step_key == step_key
            {
                self.cursor += 1;
            }
            return Ok(StepDecision::Replay {
                step_key,
                payload_cbor: raw_bytes,
            });
        }

        if self.cursor < self.replay_history.len() {
            let expected = &self.replay_history[self.cursor];
            if expected.step_key == step_key && expected.kind == EventKind::StepCompleted {
                let payload = expected.payload.clone().unwrap_or(EventPayload::InlineCbor {
                    bytes: Vec::new(),
                });
                let bytes = load_payload_bytes(&*self.store, &payload).await?;
                self.cursor += 1;
                return Ok(StepDecision::Replay {
                    step_key,
                    payload_cbor: bytes,
                });
            }

            match self.config.replay_mode {
                ReplayMode::Strict => {
                    return Err(ForkstepError::NonDeterminism {
                        expected: expected.step_key.clone(),
                        actual: step_key,
                        cursor: self.cursor,
                    });
                }
                ReplayMode::Lenient => {
                    // Truncate remaining divergent replay history and execute live
                    self.replay_history.truncate(self.cursor);
                }
            }
        }

        let seq = self.take_seq();
        Ok(StepDecision::Execute { step_key, seq })
    }

    /// Record optional `step_started` marker prior to side-effect execution.
    pub async fn record_step_started(&mut self, step_key: &str) -> Result<()> {
        let now = self.clock.now_ms();
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key: step_key.to_string(),
            kind: EventKind::StepStarted,
            attempt: 1,
            started_at_ms: now,
            finished_at_ms: now,
            input_hash: None,
            payload: None,
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await
    }

    /// Persist a completed step's canonical CBOR output and advance the run head.
    pub async fn complete_step(
        &mut self,
        step_key: &str,
        seq: u64,
        raw_cbor: Vec<u8>,
        started_at_ms: i64,
        attempt: u32,
        input_hash: Option<String>,
    ) -> Result<()> {
        let finished_at_ms = self.clock.now_ms();
        let payload = self.store_payload(raw_cbor).await?;
        let duration_ms = finished_at_ms.saturating_sub(started_at_ms).max(0) as u64;
        let ev = StepEvent {
            seq,
            step_key: step_key.to_string(),
            kind: EventKind::StepCompleted,
            attempt,
            started_at_ms,
            finished_at_ms,
            input_hash,
            payload: Some(payload),
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics {
                duration_ms,
                custom: std::mem::take(&mut self.pending_metrics),
            },
        };
        self.persist_event(&ev).await
    }

    /// Record a failed step attempt and return retry delay or `ERR_STEP_EXHAUSTED`.
    #[allow(clippy::too_many_arguments)]
    pub async fn fail_step(
        &mut self,
        step_key: &str,
        error_code: &str,
        message: &str,
        retryable: bool,
        attempt: u32,
        started_at_ms: i64,
        policy: Option<&RetryPolicy>,
    ) -> Result<FailDecision> {
        let finished_at_ms = self.clock.now_ms();
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key: step_key.to_string(),
            kind: EventKind::StepFailed,
            attempt,
            started_at_ms,
            finished_at_ms,
            input_hash: None,
            payload: None,
            error: Some(StepErrorRecord {
                error_code: error_code.to_string(),
                message: message.to_string(),
                retryable,
            }),
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics {
                duration_ms: finished_at_ms.saturating_sub(started_at_ms).max(0) as u64,
                custom: BTreeMap::new(),
            },
        };
        self.persist_event(&ev).await?;

        let pol = policy.unwrap_or(&self.config.default_retry);
        if retryable && attempt < pol.max_attempts {
            let delay_ms = pol.delay_ms(attempt, seq.wrapping_add(finished_at_ms as u64));
            Ok(FailDecision::Retry { delay_ms })
        } else {
            Ok(FailDecision::Exhausted {
                error: ForkstepError::StepExhausted {
                    step_key: step_key.to_string(),
                    attempts: attempt,
                    message: message.to_string(),
                },
            })
        }
    }

    /// Deterministic recorded timestamp (`ctx.now()`).
    pub async fn now(&mut self) -> Result<i64> {
        let step_key = self.next_step_key("__clock");
        if self.cursor < self.replay_history.len() {
            let expected = &self.replay_history[self.cursor];
            if expected.step_key == step_key && expected.kind == EventKind::ClockRead {
                let bytes = match &expected.payload {
                    Some(p) => load_payload_bytes(&*self.store, p).await?,
                    None => {
                        return Err(ForkstepError::CorruptTape(
                            "clock_read event missing payload".into(),
                        ))
                    }
                };
                self.cursor += 1;
                return from_cbor::<i64>(&bytes);
            }
            if self.config.replay_mode == ReplayMode::Strict {
                return Err(ForkstepError::NonDeterminism {
                    expected: expected.step_key.clone(),
                    actual: step_key,
                    cursor: self.cursor,
                });
            }
            self.replay_history.truncate(self.cursor);
        }

        let ts = self.clock.now_ms();
        let raw = to_canonical_cbor(&ts)?;
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key,
            kind: EventKind::ClockRead,
            attempt: 1,
            started_at_ms: ts,
            finished_at_ms: ts,
            input_hash: None,
            payload: Some(EventPayload::InlineCbor { bytes: raw }),
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await?;
        Ok(ts)
    }

    /// Deterministic recorded UUIDv7 (`ctx.uuid()`).
    pub async fn uuid(&mut self) -> Result<String> {
        let step_key = self.next_step_key("__uuid");
        if self.cursor < self.replay_history.len() {
            let expected = &self.replay_history[self.cursor];
            if expected.step_key == step_key && expected.kind == EventKind::RngSeed {
                let bytes = match &expected.payload {
                    Some(p) => load_payload_bytes(&*self.store, p).await?,
                    None => {
                        return Err(ForkstepError::CorruptTape(
                            "rng_seed event missing payload".into(),
                        ))
                    }
                };
                self.cursor += 1;
                return from_cbor::<String>(&bytes);
            }
            if self.config.replay_mode == ReplayMode::Strict {
                return Err(ForkstepError::NonDeterminism {
                    expected: expected.step_key.clone(),
                    actual: step_key,
                    cursor: self.cursor,
                });
            }
            self.replay_history.truncate(self.cursor);
        }

        let ts = self.clock.now_ms();
        let seq = self.take_seq();
        let val = generate_uuidv7(ts, seq);
        let raw = to_canonical_cbor(&val)?;
        let ev = StepEvent {
            seq,
            step_key,
            kind: EventKind::RngSeed,
            attempt: 1,
            started_at_ms: ts,
            finished_at_ms: ts,
            input_hash: None,
            payload: Some(EventPayload::InlineCbor { bytes: raw }),
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await?;
        Ok(val)
    }

    /// Durable timer (`ctx.sleep(name, durationMs)`). Suspends run cleanly until `now >= wake_at_ms`.
    pub async fn sleep(&mut self, name: &str, duration_ms: u64) -> Result<()> {
        let step_key = self.next_step_key(name);
        let now = self.clock.now_ms();

        if self.cursor < self.replay_history.len() {
            let expected = &self.replay_history[self.cursor];
            if expected.step_key == step_key && expected.kind == EventKind::SleepScheduled {
                let wake_at = expected.wake_at_ms.unwrap_or(0);
                if now >= wake_at {
                    self.cursor += 1;
                    return Ok(());
                }
                self.suspend().await?;
                return Err(ForkstepError::RunSuspended {
                    run_id: self.head.run_id.clone(),
                    step_key,
                    reason: format!("sleeping until {wake_at}"),
                    wake_at_ms: Some(wake_at),
                    signal_name: None,
                });
            }
            if self.config.replay_mode == ReplayMode::Strict {
                return Err(ForkstepError::NonDeterminism {
                    expected: expected.step_key.clone(),
                    actual: step_key,
                    cursor: self.cursor,
                });
            }
            self.replay_history.truncate(self.cursor);
        }

        let wake_at_ms = now + duration_ms as i64;
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key: step_key.clone(),
            kind: EventKind::SleepScheduled,
            attempt: 1,
            started_at_ms: now,
            finished_at_ms: now,
            input_hash: None,
            payload: None,
            error: None,
            wake_at_ms: Some(wake_at_ms),
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await?;

        if duration_ms == 0 {
            return Ok(());
        }

        self.suspend().await?;
        Err(ForkstepError::RunSuspended {
            run_id: self.head.run_id.clone(),
            step_key,
            reason: format!("sleeping until {wake_at_ms}"),
            wake_at_ms: Some(wake_at_ms),
            signal_name: None,
        })
    }

    /// Durable external signal wait (`ctx.waitForSignal(name, timeoutMs?)`).
    pub async fn wait_for_signal(
        &mut self,
        signal_name: &str,
        _timeout_ms: Option<u64>,
    ) -> Result<Vec<u8>> {
        let step_key = self.next_step_key(signal_name);
        let now = self.clock.now_ms();

        // Check whether we already have a recorded `signal_waiting` cursor entry
        let mut already_waiting = false;
        if self.cursor < self.replay_history.len() {
            let expected = &self.replay_history[self.cursor];
            if expected.step_key == step_key && expected.kind == EventKind::SignalWaiting {
                already_waiting = true;
                self.cursor += 1;
            } else if self.config.replay_mode == ReplayMode::Strict {
                return Err(ForkstepError::NonDeterminism {
                    expected: expected.step_key.clone(),
                    actual: step_key,
                    cursor: self.cursor,
                });
            } else {
                self.replay_history.truncate(self.cursor);
            }
        }

        // If a signal payload was already delivered, consume and return it immediately!
        if let Some(queue) = self.signal_queues.get_mut(signal_name) {
            if let Some(payload) = queue.pop_front() {
                return Ok(payload);
            }
        }

        if !already_waiting {
            let seq = self.take_seq();
            let ev = StepEvent {
                seq,
                step_key: step_key.clone(),
                kind: EventKind::SignalWaiting,
                attempt: 1,
                started_at_ms: now,
                finished_at_ms: now,
                input_hash: None,
                payload: None,
                error: None,
                wake_at_ms: None,
                signal_name: Some(signal_name.to_string()),
                metrics: EventMetrics::default(),
            };
            self.persist_event(&ev).await?;
        }

        self.suspend().await?;
        Err(ForkstepError::RunSuspended {
            run_id: self.head.run_id.clone(),
            step_key,
            reason: format!("waiting for signal `{signal_name}`"),
            wake_at_ms: None,
            signal_name: Some(signal_name.to_string()),
        })
    }

    async fn suspend(&mut self) -> Result<()> {
        let now = self.clock.now_ms();
        self.head.status = RunStatus::Suspended;
        self.head.lease = None;
        self.head.updated_at_ms = now;
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        self.released = true;
        Ok(())
    }

    /// Complete the run cleanly, append `run_completed`, and release the lease.
    pub async fn finish_ok(&mut self) -> Result<()> {
        if self.released {
            return Ok(());
        }
        let now = self.clock.now_ms();
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key: "__run_completed".to_string(),
            kind: EventKind::RunCompleted,
            attempt: 1,
            started_at_ms: self.head.created_at_ms,
            finished_at_ms: now,
            input_hash: None,
            payload: None,
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await?;
        self.head.status = RunStatus::Completed;
        self.head.lease = None;
        self.head.updated_at_ms = now;
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        self.released = true;
        Ok(())
    }

    /// Mark the run failed, append `run_failed`, and release the lease.
    pub async fn finish_err(&mut self, error_code: &str, message: &str) -> Result<()> {
        if self.released {
            return Ok(());
        }
        let now = self.clock.now_ms();
        let seq = self.take_seq();
        let ev = StepEvent {
            seq,
            step_key: "__run_failed".to_string(),
            kind: EventKind::RunFailed,
            attempt: 1,
            started_at_ms: self.head.created_at_ms,
            finished_at_ms: now,
            input_hash: None,
            payload: None,
            error: Some(StepErrorRecord {
                error_code: error_code.to_string(),
                message: message.to_string(),
                retryable: false,
            }),
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics::default(),
        };
        self.persist_event(&ev).await?;
        self.head.status = RunStatus::Failed;
        self.head.lease = None;
        self.head.updated_at_ms = now;
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        self.released = true;
        Ok(())
    }

    /// Extend the active run lease TTL via CAS. No-op if the lease has already been released.
    pub async fn renew_lease(&mut self) -> Result<()> {
        if self.released {
            return Ok(());
        }
        let now = self.clock.now_ms();
        self.head.updated_at_ms = now;
        if let Some(lease) = &mut self.head.lease {
            lease.expires_at_ms = now + self.config.lease_ttl_ms;
        } else {
            self.head.lease = Some(RunLease {
                owner_id: self.config.worker_id.clone(),
                expires_at_ms: now + self.config.lease_ttl_ms,
            });
        }
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        Ok(())
    }

    /// Release lease without marking run completed/failed (e.g., crash or aborted caller).
    pub async fn release_lease(&mut self) -> Result<()> {
        if self.released {
            return Ok(());
        }
        let now = self.clock.now_ms();
        self.head.lease = None;
        self.head.updated_at_ms = now;
        self.etag = self.store.put_head_cas(&self.head, Some(&self.etag)).await?;
        self.released = true;
        Ok(())
    }
}

pub(crate) async fn load_payload_bytes<S: TapeStore>(
    store: &S,
    payload: &EventPayload,
) -> Result<Vec<u8>> {
    match payload {
        EventPayload::InlineCbor { bytes } => Ok(bytes.clone()),
        EventPayload::BlobRef { hash, .. } => {
            let compressed = store.get_blob(hash).await?.ok_or_else(|| {
                ForkstepError::CorruptTape(format!("missing blob `{hash}` referenced by tape"))
            })?;
            decode_blob(hash, &compressed)
        }
    }
}
