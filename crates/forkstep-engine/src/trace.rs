use std::collections::BTreeMap;

use forkstep_core::{EventKind, RunStatus};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AncestryLink {
    pub run_id: String,
    pub fork_seq: Option<u64>,
    pub event_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceStep {
    pub source_run_id: String,
    pub seq: u64,
    pub step_key: String,
    pub kind: EventKind,
    pub attempt: u32,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub duration_ms: u64,
    pub payload_kind: Option<String>,
    pub payload_bytes: Option<u64>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub signal_name: Option<String>,
    pub wake_at_ms: Option<i64>,
    pub metrics: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunTrace {
    pub run_id: String,
    pub status: RunStatus,
    pub latest_seq: u64,
    pub ancestry: Vec<AncestryLink>,
    pub steps: Vec<TraceStep>,
    pub total_duration_ms: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}
