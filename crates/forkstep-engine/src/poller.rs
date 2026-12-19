use std::future::Future;

use forkstep_core::{ForkstepError, Result};
use forkstep_store::TapeStore;

use crate::runner::Runner;

/// Outcome of a single `WakePoller::poll_once` tick.
#[derive(Debug, Default)]
pub struct PollReport {
    pub dispatched: Vec<String>,
    pub failed: Vec<(String, ForkstepError)>,
}

/// Default backoff (5s) applied to a failing due run so it cannot starve newer due runs.
pub const DEFAULT_POLL_RETRY_BACKOFF_MS: i64 = 5_000;

/// Lightweight wake-index poller that discovers due suspended/signaled runs
/// without scanning `runs/`.
pub struct WakePoller<S: TapeStore> {
    runner: Runner<S>,
    batch_limit: usize,
    retry_backoff_ms: Option<i64>,
}

impl<S: TapeStore + 'static> WakePoller<S> {
    pub fn new(runner: Runner<S>, batch_limit: usize) -> Self {
        Self {
            runner,
            batch_limit: batch_limit.max(1),
            retry_backoff_ms: Some(DEFAULT_POLL_RETRY_BACKOFF_MS),
        }
    }

    /// Configure how long a failed due run is deferred in the wake index (`None` disables deferral).
    pub fn with_retry_backoff_ms(mut self, backoff_ms: Option<i64>) -> Self {
        self.retry_backoff_ms = backoff_ms.filter(|&ms| ms > 0);
        self
    }

    /// Execute one poll tick: query `list_due_runs`, invoke `handler(run_id)` for every due run
    /// without short-circuiting on handler failures, defer failing runs when backoff is enabled,
    /// and return a `PollReport` containing both dispatched and failed runs.
    pub async fn poll_once<F, Fut>(&self, mut handler: F) -> Result<PollReport>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let due = self.runner.list_due_runs(self.batch_limit).await?;
        let mut report = PollReport::default();
        for run_id in due {
            match handler(run_id.clone()).await {
                Ok(()) => report.dispatched.push(run_id),
                Err(err) => {
                    if let Some(backoff_ms) = self.retry_backoff_ms {
                        let _ = self.runner.defer_due_wake(&run_id, backoff_ms).await;
                    }
                    report.failed.push((run_id, err));
                }
            }
        }
        Ok(report)
    }

    /// Continuously poll on `interval` until `shutdown` resolves.
    /// Every tick result (store errors and per-run failures) is passed to `on_tick`.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn run_loop<F, Fut, E>(
        &self,
        interval: std::time::Duration,
        mut shutdown: tokio::sync::oneshot::Receiver<()>,
        mut handler: F,
        mut on_tick: E,
    ) -> Result<()>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<()>>,
        E: FnMut(Result<PollReport>),
    {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                _ = ticker.tick() => {
                    on_tick(self.poll_once(&mut handler).await);
                }
            }
        }
        Ok(())
    }
}
