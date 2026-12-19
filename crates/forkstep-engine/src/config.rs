use std::collections::BTreeMap;

use forkstep_core::{DEFAULT_INLINE_THRESHOLD_BYTES, EventPayload, KeyRing, RedactionPolicy, RunStatus};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_ms: u64,
    pub backoff: f64,
    #[serde(default = "default_true")]
    pub jitter: bool,
}

fn default_true() -> bool {
    true
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_ms: 500,
            backoff: 2.0,
            jitter: true,
        }
    }
}

impl RetryPolicy {
    /// Calculate exponential backoff delay (ms) for a failed attempt (1-indexed).
    pub fn delay_ms(&self, attempt: u32, seed: u64) -> u64 {
        let exp = attempt.saturating_sub(1) as i32;
        let base = (self.initial_ms as f64) * self.backoff.powi(exp);
        if self.jitter {
            // Deterministic ±15% jitter derived from seed (safe across replay & wasm).
            let frac = ((seed % 31) as f64 - 15.0) / 100.0;
            (base * (1.0 + frac)).max(1.0).round() as u64
        } else {
            base.max(1.0).round() as u64
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayMode {
    #[default]
    Strict,
    Lenient,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerConfig {
    pub inline_threshold_bytes: usize,
    pub lease_ttl_ms: i64,
    pub default_retry: RetryPolicy,
    pub replay_mode: ReplayMode,
    pub compress_events: bool,
    pub worker_id: String,
    #[serde(skip)]
    pub encryption: Option<KeyRing>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redaction: Option<RedactionPolicy>,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            inline_threshold_bytes: DEFAULT_INLINE_THRESHOLD_BYTES,
            lease_ttl_ms: 30_000,
            default_retry: RetryPolicy::default(),
            replay_mode: ReplayMode::Strict,
            compress_events: true,
            worker_id: format!("worker-{}", crate::clock::generate_id_suffix()),
            encryption: None,
            redaction: None,
        }
    }
}

/// Retention policy for pruning expired terminal runs safely (leaf-first).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionPolicy {
    pub older_than_ms: i64,
    pub statuses: Vec<RunStatus>,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            older_than_ms: 30 * 24 * 60 * 60 * 1000, // 30 days
            statuses: vec![RunStatus::Completed, RunStatus::Failed, RunStatus::Cancelled],
        }
    }
}

/// Summary returned by `Runner::prune_runs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PruneReport {
    pub scanned_runs: usize,
    pub deleted_runs: Vec<String>,
    pub skipped_with_children: Vec<String>,
}

/// Default grace period (10 minutes) before `gc_blobs` deletes unreferenced blobs.
pub const DEFAULT_BLOB_GC_MIN_AGE_MS: i64 = 10 * 60 * 1000;

/// Summary returned by `Runner::gc_blobs` / `Runner::gc_blobs_with_grace`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub scanned_blobs: usize,
    pub retained_blobs: usize,
    pub skipped_recent_blobs: usize,
    pub deleted_blobs: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StepOptions {
    pub retry: Option<RetryPolicy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StepSelector {
    Seq(u64),
    Name(String),
}

#[derive(Debug, Clone)]
pub struct ForkOptions {
    pub from_step: StepSelector,
    pub new_run_id: String,
    pub overrides: BTreeMap<String, Vec<u8>>, // step_key -> raw canonical CBOR bytes
}

impl ForkOptions {
    pub fn from_name(step_name: impl Into<String>, new_run_id: impl Into<String>) -> Self {
        Self {
            from_step: StepSelector::Name(step_name.into()),
            new_run_id: new_run_id.into(),
            overrides: BTreeMap::new(),
        }
    }

    pub fn from_seq(seq: u64, new_run_id: impl Into<String>) -> Self {
        Self {
            from_step: StepSelector::Seq(seq),
            new_run_id: new_run_id.into(),
            overrides: BTreeMap::new(),
        }
    }

    pub fn with_override_cbor(mut self, step_key: impl Into<String>, raw_cbor: Vec<u8>) -> Self {
        self.overrides.insert(step_key.into(), raw_cbor);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkHandle {
    pub source_run_id: String,
    pub new_run_id: String,
    pub fork_seq: u64,
    pub from_step: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedOverride {
    pub payload: EventPayload,
}
