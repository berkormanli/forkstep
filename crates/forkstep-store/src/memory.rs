use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use forkstep_core::{ForkstepError, Result, RunHead};

use crate::TapeStore;

#[derive(Default)]
struct Inner {
    heads: BTreeMap<String, (RunHead, u64)>,
    events: BTreeMap<String, BTreeMap<u64, Vec<u8>>>,
    blobs: BTreeMap<String, (Vec<u8>, i64)>,
    wakes: BTreeSet<(i64, String)>,
}

/// Thread-safe, WASM-portable in-memory `TapeStore` with strict CAS ETag fencing,
/// wake index, and lifecycle/GC support.
#[derive(Clone, Default)]
pub struct MemoryStore {
    inner: Arc<Mutex<Inner>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl TapeStore for MemoryStore {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        Ok(guard
            .heads
            .get(run_id)
            .map(|(h, ver)| (h.clone(), ver.to_string())))
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        match (guard.heads.get(&head.run_id), expected_etag) {
            (None, None) => {
                let ver = 1u64;
                guard.heads.insert(head.run_id.clone(), (head.clone(), ver));
                Ok(ver.to_string())
            }
            (Some((existing, _)), None) => {
                let owner = existing
                    .lease
                    .as_ref()
                    .map(|l| l.owner_id.clone())
                    .unwrap_or_else(|| "existing-run".into());
                Err(ForkstepError::LeaseHeld {
                    run_id: head.run_id.clone(),
                    owner,
                })
            }
            (Some((existing, cur_ver)), Some(exp)) => {
                let cur_str = cur_ver.to_string();
                if cur_str != exp {
                    let owner = existing
                        .lease
                        .as_ref()
                        .map(|l| l.owner_id.clone())
                        .unwrap_or_else(|| "cas-conflict".into());
                    return Err(ForkstepError::LeaseHeld {
                        run_id: head.run_id.clone(),
                        owner,
                    });
                }
                let next_ver = cur_ver + 1;
                guard
                    .heads
                    .insert(head.run_id.clone(), (head.clone(), next_ver));
                Ok(next_ver.to_string())
            }
            (None, Some(_)) => Err(ForkstepError::NotFound(format!(
                "run `{}` does not exist for CAS update",
                head.run_id
            ))),
        }
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        let run_events = guard.events.entry(run_id.to_string()).or_default();
        if let Some(existing) = run_events.get(&seq) {
            if existing == &raw_evt_bytes {
                return Ok(());
            }
            return Err(ForkstepError::CorruptTape(format!(
                "immutable event conflict for run `{run_id}` seq {seq}"
            )));
        }
        run_events.insert(seq, raw_evt_bytes);
        Ok(())
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        let Some(run_events) = guard.events.get(run_id) else {
            return Ok(Vec::new());
        };
        let out = run_events
            .iter()
            .filter(|(seq, _)| max_seq.map(|m| **seq <= m).unwrap_or(true))
            .map(|(_, bytes)| bytes.clone())
            .collect();
        Ok(out)
    }

    async fn put_blob(&self, hash: &str, _raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        let now = crate::wall_clock_ms();
        guard
            .blobs
            .entry(hash.to_string())
            .or_insert((data_zstd, now));
        Ok(())
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        Ok(guard.blobs.get(hash).map(|(b, _)| b.clone()))
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        Ok(guard.heads.keys().cloned().collect())
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        guard.wakes.insert((wake_at_ms, run_id.to_string()));
        Ok(())
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        guard.wakes.remove(&(wake_at_ms, run_id.to_string()));
        Ok(())
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for (ts, rid) in &guard.wakes {
            if *ts > now_ms || out.len() >= limit {
                break;
            }
            if seen.insert(rid.clone()) {
                out.push(rid.clone());
            }
        }
        Ok(out)
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        guard.heads.remove(run_id);
        guard.events.remove(run_id);
        guard.wakes.retain(|(_, rid)| rid != run_id);
        Ok(())
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        Ok(guard.blobs.keys().cloned().collect())
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        Ok(guard
            .blobs
            .iter()
            .map(|(h, (_, ts))| (h.clone(), Some(*ts)))
            .collect())
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ForkstepError::Storage("memory store lock poisoned".into()))?;
        guard.blobs.remove(hash);
        Ok(())
    }
}
