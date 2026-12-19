use std::future::Future;

use forkstep_core::Result;
use forkstep_store::TapeStore;

use crate::runner::Runner;

/// Lightweight wake-index poller that discovers due suspended/signaled runs
/// without scanning `runs/`.
pub struct WakePoller<S: TapeStore> {
    runner: Runner<S>,
    batch_limit: usize,
}

impl<S: TapeStore + 'static> WakePoller<S> {
    pub fn new(runner: Runner<S>, batch_limit: usize) -> Self {
        Self {
            runner,
            batch_limit: batch_limit.max(1),
        }
    }

    /// Execute one poll tick: query `list_due_runs`, invoke `handler(run_id)` for each,
    /// and return the list of dispatched run IDs.
    pub async fn poll_once<F, Fut>(&self, mut handler: F) -> Result<Vec<String>>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let due = self.runner.list_due_runs(self.batch_limit).await?;
        let mut dispatched = Vec::with_capacity(due.len());
        for run_id in due {
            handler(run_id.clone()).await?;
            dispatched.push(run_id);
        }
        Ok(dispatched)
    }

    /// Continuously poll on `interval` until `shutdown` resolves.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn run_loop<F, Fut>(
        &self,
        interval: std::time::Duration,
        mut shutdown: tokio::sync::oneshot::Receiver<()>,
        mut handler: F,
    ) -> Result<()>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                _ = ticker.tick() => {
                    let _ = self.poll_once(&mut handler).await;
                }
            }
        }
        Ok(())
    }
}
