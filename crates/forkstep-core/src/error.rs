use thiserror::Error;

pub type Result<T> = std::result::Result<T, ForkstepError>;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ForkstepError {
    #[error("ERR_NONDETERMINISM: expected step_key `{expected}`, got `{actual}` at cursor {cursor}")]
    NonDeterminism {
        expected: String,
        actual: String,
        cursor: usize,
    },

    #[error("ERR_LEASE_HELD: run `{run_id}` is currently leased by `{owner}`")]
    LeaseHeld { run_id: String, owner: String },

    #[error("ERR_STEP_EXHAUSTED: step `{step_key}` failed after {attempts} attempts: {message}")]
    StepExhausted {
        step_key: String,
        attempts: u32,
        message: String,
    },

    #[error("ERR_RUN_SUSPENDED: run `{run_id}` suspended at `{step_key}` ({reason})")]
    RunSuspended {
        run_id: String,
        step_key: String,
        reason: String,
        wake_at_ms: Option<i64>,
        signal_name: Option<String>,
    },

    #[error("ERR_SIGNAL_TIMEOUT: run `{run_id}` timed out waiting for signal `{signal_name}` at {deadline_ms}")]
    SignalTimeout {
        run_id: String,
        signal_name: String,
        deadline_ms: i64,
    },

    #[error("ERR_RUN_CANCELLED: run `{run_id}` was cancelled")]
    RunCancelled {
        run_id: String,
        reason: Option<String>,
    },

    #[error("ERR_CORRUPT_TAPE: {0}")]
    CorruptTape(String),

    #[error("ERR_NOT_FOUND: {0}")]
    NotFound(String),

    #[error("ERR_STORAGE: {0}")]
    Storage(String),

    #[error("ERR_INVALID_ARGUMENT: {0}")]
    InvalidArgument(String),
}

impl ForkstepError {
    /// Returns the canonical cross-language error code defined in the Forkstep API reference.
    pub fn code(&self) -> &'static str {
        match self {
            ForkstepError::NonDeterminism { .. } => "ERR_NONDETERMINISM",
            ForkstepError::LeaseHeld { .. } => "ERR_LEASE_HELD",
            ForkstepError::StepExhausted { .. } => "ERR_STEP_EXHAUSTED",
            ForkstepError::RunSuspended { .. } => "ERR_RUN_SUSPENDED",
            ForkstepError::SignalTimeout { .. } => "ERR_SIGNAL_TIMEOUT",
            ForkstepError::RunCancelled { .. } => "ERR_RUN_CANCELLED",
            ForkstepError::CorruptTape(_) => "ERR_CORRUPT_TAPE",
            ForkstepError::NotFound(_) => "ERR_NOT_FOUND",
            ForkstepError::Storage(_) => "ERR_STORAGE",
            ForkstepError::InvalidArgument(_) => "ERR_INVALID_ARGUMENT",
        }
    }
}
