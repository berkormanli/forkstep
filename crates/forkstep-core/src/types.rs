use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const SPEC_VERSION: u32 = 1;
pub const DEFAULT_INLINE_THRESHOLD_BYTES: usize = 16_384; // 16 KiB

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    Suspended,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkParent {
    pub run_id: String,
    pub fork_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLease {
    pub owner_id: String,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHead {
    pub spec_version: u32,
    pub run_id: String,
    pub status: RunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ForkParent>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub overrides: BTreeMap<String, EventPayload>,
    pub latest_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<RunLease>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl RunHead {
    pub fn new(run_id: impl Into<String>, now_ms: i64) -> Self {
        Self {
            spec_version: SPEC_VERSION,
            run_id: run_id.into(),
            status: RunStatus::Running,
            parent: None,
            overrides: BTreeMap::new(),
            latest_seq: 0,
            lease: None,
            wake_at_ms: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    StepStarted,
    StepCompleted,
    StepFailed,
    SleepScheduled,
    SignalWaiting,
    SignalReceived,
    RngSeed,
    ClockRead,
    RunCompleted,
    RunFailed,
    RunCancelled,
    VersionMarker,
}

impl EventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            EventKind::StepStarted => "step_started",
            EventKind::StepCompleted => "step_completed",
            EventKind::StepFailed => "step_failed",
            EventKind::SleepScheduled => "sleep_scheduled",
            EventKind::SignalWaiting => "signal_waiting",
            EventKind::SignalReceived => "signal_received",
            EventKind::RngSeed => "rng_seed",
            EventKind::ClockRead => "clock_read",
            EventKind::RunCompleted => "run_completed",
            EventKind::RunFailed => "run_failed",
            EventKind::RunCancelled => "run_cancelled",
            EventKind::VersionMarker => "version_marker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "encoding", rename_all = "snake_case")]
pub enum EventPayload {
    InlineCbor { bytes: Vec<u8> },
    BlobRef { hash: String, raw_len: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepErrorRecord {
    pub error_code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EventMetrics {
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub custom: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepEvent {
    pub seq: u64,
    pub step_key: String,
    pub kind: EventKind,
    #[serde(default = "default_attempt")]
    pub attempt: u32,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<EventPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<StepErrorRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_name: Option<String>,
    #[serde(default)]
    pub metrics: EventMetrics,
}

fn default_attempt() -> u32 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatMetadata {
    pub spec_version: u32,
    pub compression: String,
    pub inline_threshold_bytes: usize,
}

impl Default for FormatMetadata {
    fn default() -> Self {
        Self {
            spec_version: SPEC_VERSION,
            compression: "zstd".to_string(),
            inline_threshold_bytes: DEFAULT_INLINE_THRESHOLD_BYTES,
        }
    }
}
