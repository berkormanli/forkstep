use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;

use forkstep_core::{
    encode_event, to_canonical_cbor, EventKind, EventMetrics, EventPayload, ForkParent,
    ForkstepError, KeyRing, RedactionPolicy, Result, RunHead, RunStatus, StepEvent,
};
use forkstep_engine::{
    ForkOptions, MockClock, ReplayMode, RetentionPolicy, RetryPolicy, Runner, RunnerConfig,
    StepOptions, WakePoller,
};
use forkstep_store::{MemoryStore, SqliteStore, TapeStore};

/// Store wrapper that can inject crashes before or after `append_event`.
#[derive(Clone)]
struct FaultInjectingStore<S: TapeStore> {
    inner: S,
    fail_before_append: Arc<AtomicBool>,
    fail_after_append: Arc<AtomicBool>,
    target_seq: u64,
}

impl<S: TapeStore> FaultInjectingStore<S> {
    fn new(inner: S, target_seq: u64) -> Self {
        Self {
            inner,
            fail_before_append: Arc::new(AtomicBool::new(false)),
            fail_after_append: Arc::new(AtomicBool::new(false)),
            target_seq,
        }
    }
}

#[async_trait::async_trait]
impl<S: TapeStore> TapeStore for FaultInjectingStore<S> {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        self.inner.get_head(run_id).await
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        self.inner.put_head_cas(head, expected_etag).await
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        if seq == self.target_seq && self.fail_before_append.swap(false, Ordering::SeqCst) {
            return Err(ForkstepError::Storage("simulated crash BEFORE tape commit".into()));
        }
        self.inner.append_event(run_id, seq, raw_evt_bytes).await?;
        if seq == self.target_seq && self.fail_after_append.swap(false, Ordering::SeqCst) {
            return Err(ForkstepError::Storage("simulated crash AFTER tape commit".into()));
        }
        Ok(())
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        self.inner.load_events(run_id, max_seq).await
    }

    async fn put_blob(&self, hash: &str, raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        self.inner.put_blob(hash, raw_len, data_zstd).await
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get_blob(hash).await
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        self.inner.list_runs().await
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        self.inner.put_wake_entry(wake_at_ms, run_id).await
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        self.inner.delete_wake_entry(wake_at_ms, run_id).await
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        self.inner.list_due_runs(now_ms, limit).await
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        self.inner.delete_run(run_id).await
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        self.inner.list_blobs().await
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        self.inner.list_blobs_with_timestamps().await
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        self.inner.delete_blob(hash).await
    }
}

#[tokio::test]
async fn crash_after_step_5_resumes_with_zero_reexecution() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(1_766_130_000_000));
    let config = RunnerConfig {
        default_retry: RetryPolicy {
            max_attempts: 1,
            initial_ms: 1,
            backoff: 1.0,
            jitter: false,
        },
        ..Default::default()
    };
    let runner = Runner::new(store, config).with_clock(clock.clone());
    let executions = Arc::new(AtomicU32::new(0));
    let should_crash = Arc::new(AtomicBool::new(true));

    let run_wf = |exec: Arc<AtomicU32>, crash: Arc<AtomicBool>, r: Runner<MemoryStore>| async move {
        r.run("crash-10-steps", |ctx| async move {
            let mut sum = 0u32;
            for i in 1..=10u32 {
                let exec_c = exec.clone();
                let crash_c = crash.clone();
                let val: u32 = ctx
                    .step(&format!("step-{i}"), move || {
                        let e = exec_c.clone();
                        let c = crash_c.clone();
                        async move {
                            e.fetch_add(1, Ordering::SeqCst);
                            if i == 6 && c.swap(false, Ordering::SeqCst) {
                                return Err(ForkstepError::Storage("simulated process crash".into()));
                            }
                            Ok(i * 10)
                        }
                    })
                    .await?;
                sum += val;
            }
            Ok(sum)
        })
        .await
    };

    let first = run_wf(executions.clone(), should_crash.clone(), runner.clone()).await;
    assert!(first.is_err());
    // Steps 1..=5 succeeded, step 6 crashed once -> 6 total invocations
    assert_eq!(executions.load(Ordering::SeqCst), 6);

    let second = run_wf(executions.clone(), should_crash.clone(), runner.clone())
        .await
        .unwrap();
    assert_eq!(second, 550);
    // Resume replayed 1..=5 with ZERO re-execution and ran 6..=10 -> +5 = 11 total invocations
    assert_eq!(executions.load(Ordering::SeqCst), 11);

    let trace = runner.inspect("crash-10-steps").await.unwrap();
    assert_eq!(trace.status, RunStatus::Completed);
}

#[tokio::test]
async fn crash_injection_before_and_after_tape_commit() {
    // 1. Crash BEFORE commit on seq 3 -> step 3 re-executes cleanly on resume
    let store_a = FaultInjectingStore::new(MemoryStore::new(), 3);
    store_a.fail_before_append.store(true, Ordering::SeqCst);
    let clock = Arc::new(MockClock::new(10_000));
    let runner_a = Runner::new(
        store_a.clone(),
        RunnerConfig {
            default_retry: RetryPolicy {
                max_attempts: 1,
                initial_ms: 1,
                backoff: 1.0,
                jitter: false,
            },
            ..Default::default()
        },
    )
    .with_clock(clock.clone());

    let step3_calls = Arc::new(AtomicU32::new(0));
    let wf = |calls: Arc<AtomicU32>, r: Runner<FaultInjectingStore<MemoryStore>>| async move {
        r.run("fault-before", |ctx| async move {
            let _: String = ctx.step("s1", || async { Ok("a".into()) }).await?;
            let _: String = ctx.step("s2", || async { Ok("b".into()) }).await?;
            let c = calls.clone();
            let v: String = ctx
                .step("s3", move || {
                    let cc = c.clone();
                    async move {
                        cc.fetch_add(1, Ordering::SeqCst);
                        Ok("c".into())
                    }
                })
                .await?;
            Ok(v)
        })
        .await
    };
    assert!(wf(step3_calls.clone(), runner_a.clone()).await.is_err());
    assert_eq!(step3_calls.load(Ordering::SeqCst), 1);
    let out = wf(step3_calls.clone(), runner_a.clone()).await.unwrap();
    assert_eq!(out, "c");
    assert_eq!(step3_calls.load(Ordering::SeqCst), 2);

    // 2. Crash AFTER commit on seq 3 (before head CAS update) -> step 3 is NOT re-executed on resume!
    let store_b = FaultInjectingStore::new(MemoryStore::new(), 3);
    store_b.fail_after_append.store(true, Ordering::SeqCst);
    let runner_b = Runner::new(
        store_b.clone(),
        RunnerConfig {
            default_retry: RetryPolicy {
                max_attempts: 1,
                initial_ms: 1,
                backoff: 1.0,
                jitter: false,
            },
            ..Default::default()
        },
    )
    .with_clock(clock);

    let step3_b = Arc::new(AtomicU32::new(0));
    let wf_b = |calls: Arc<AtomicU32>, r: Runner<FaultInjectingStore<MemoryStore>>| async move {
        r.run("fault-after", |ctx| async move {
            let _: String = ctx.step("s1", || async { Ok("a".into()) }).await?;
            let _: String = ctx.step("s2", || async { Ok("b".into()) }).await?;
            let c = calls.clone();
            let v: String = ctx
                .step("s3", move || {
                    let cc = c.clone();
                    async move {
                        cc.fetch_add(1, Ordering::SeqCst);
                        Ok("c-committed".into())
                    }
                })
                .await?;
            Ok(v)
        })
        .await
    };
    assert!(wf_b(step3_b.clone(), runner_b.clone()).await.is_err());
    assert_eq!(step3_b.load(Ordering::SeqCst), 1);
    let out_b = wf_b(step3_b.clone(), runner_b.clone()).await.unwrap();
    assert_eq!(out_b, "c-committed");
    // Event was already persisted on seq 3, so resume replays it with ZERO re-execution!
    assert_eq!(step3_b.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn time_travel_fork_zero_copy_prefix_and_overrides() {
    let store = SqliteStore::in_memory().unwrap();
    let clock = Arc::new(MockClock::new(100_000));
    let runner = Runner::new(store.clone(), RunnerConfig::default()).with_clock(clock);
    let fetch_calls = Arc::new(AtomicU32::new(0));

    let run_agent = |model: &'static str, run_id: &'static str, fc: Arc<AtomicU32>, r: Runner<SqliteStore>| async move {
        r.run(run_id, |ctx| async move {
            let fc1 = fc.clone();
            let docs: String = ctx
                .step("fetch-docs", move || {
                    let f = fc1.clone();
                    async move {
                        f.fetch_add(1, Ordering::SeqCst);
                        Ok("SQLite R2 VFS docs".into())
                    }
                })
                .await?;
            ctx.record_metric("tokens_in", 1200.0).await;
            let plan: String = ctx.step("plan", || async { Ok(format!("plan({docs})")) }).await?;
            let summary: String = ctx
                .step("summarize", || async { Ok(format!("{model}:{plan}")) })
                .await?;
            Ok(summary)
        })
        .await
    };

    let v1 = run_agent("model-v1", "agent-1", fetch_calls.clone(), runner.clone())
        .await
        .unwrap();
    assert_eq!(v1, "model-v1:plan(SQLite R2 VFS docs)");
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);

    // Fork from "summarize" -> zero-copy shared prefix for fetch-docs & plan!
    let handle = runner
        .fork("agent-1", ForkOptions::from_name("summarize", "agent-1-v2"))
        .await
        .unwrap();
    assert_eq!(handle.fork_seq, 2);

    // Verify forked run owns ZERO copied events prior to running
    assert!(store.load_events("agent-1-v2", None).await.unwrap().is_empty());

    let v2 = run_agent("model-v2", "agent-1-v2", fetch_calls.clone(), runner.clone())
        .await
        .unwrap();
    assert_eq!(v2, "model-v2:plan(SQLite R2 VFS docs)");
    // fetch-docs was NOT re-executed!
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);

    // Verify multi-level DAG ancestry + override injection
    let ov_bytes = to_canonical_cbor(&"OVERRIDDEN DOCS".to_string()).unwrap();
    let fork_ov = ForkOptions::from_name("fetch-docs", "agent-1-v3")
        .with_override_cbor("fetch-docs#0", ov_bytes);
    runner.fork("agent-1-v2", fork_ov).await.unwrap();

    let v3 = run_agent("model-v3", "agent-1-v3", fetch_calls.clone(), runner.clone())
        .await
        .unwrap();
    assert_eq!(v3, "model-v3:plan(OVERRIDDEN DOCS)");
    assert_eq!(fetch_calls.load(Ordering::SeqCst), 1);

    let trace = runner.inspect("agent-1-v2").await.unwrap();
    assert_eq!(trace.ancestry.len(), 2);
    assert_eq!(trace.ancestry[0].run_id, "agent-1");
    assert_eq!(trace.ancestry[1].run_id, "agent-1-v2");
    assert!(trace
        .steps
        .iter()
        .any(|s| s.metrics.get("tokens_in") == Some(&1200.0)));
}

#[tokio::test]
async fn strict_vs_lenient_determinism_check() {
    let store = MemoryStore::new();
    let strict_runner = Runner::new(
        store.clone(),
        RunnerConfig {
            replay_mode: ReplayMode::Strict,
            ..Default::default()
        },
    );

    strict_runner
        .run("det-run", |ctx| async move {
            let _: i32 = ctx.step("alpha", || async { Ok(1) }).await?;
            let _: i32 = ctx.step("beta", || async { Ok(2) }).await?;
            Ok(())
        })
        .await
        .unwrap();

    // Diverging step name fails with ERR_NONDETERMINISM in strict mode
    let err = strict_runner
        .run("det-run", |ctx| async move {
            let _: i32 = ctx.step("gamma", || async { Ok(99) }).await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ERR_NONDETERMINISM");

    // Lenient mode accepts divergence and executes live
    let lenient_runner = Runner::new(
        store,
        RunnerConfig {
            replay_mode: ReplayMode::Lenient,
            ..Default::default()
        },
    );
    let out = lenient_runner
        .run("det-run", |ctx| async move {
            let v: i32 = ctx.step("gamma", || async { Ok(99) }).await?;
            Ok(v)
        })
        .await
        .unwrap();
    assert_eq!(out, 99);
}

#[tokio::test]
async fn blob_offloading_above_16kib_replays_intact() {
    let store = MemoryStore::new();
    let runner = Runner::new(store.clone(), RunnerConfig::default());
    let big = "F".repeat(32_768);
    let big_clone = big.clone();

    let first: String = runner
        .run("blob-run", |ctx| async move {
            let b = big_clone.clone();
            ctx.step("huge-llm-ctx", move || {
                let b2 = b.clone();
                async move { Ok(b2) }
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(first, big);

    let trace = runner.inspect("blob-run").await.unwrap();
    let step = trace
        .steps
        .iter()
        .find(|s| s.step_key == "huge-llm-ctx#0")
        .unwrap();
    assert_eq!(step.payload_kind.as_deref(), Some("blob_ref"));
    assert!(step.payload_bytes.unwrap() > 16_384);

    // Replay returns full payload without invoking closure
    let replayed: String = runner
        .run("blob-run", |ctx| async move {
            ctx.step("huge-llm-ctx", || async {
                Err::<String, _>(ForkstepError::Storage("should never run".into()))
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(replayed, big);
}

#[tokio::test]
async fn retry_policy_and_exhaustion() {
    let store = MemoryStore::new();
    let runner = Runner::new(
        store,
        RunnerConfig {
            default_retry: RetryPolicy {
                max_attempts: 3,
                initial_ms: 1,
                backoff: 1.0,
                jitter: false,
            },
            ..Default::default()
        },
    );

    let attempts = Arc::new(AtomicU32::new(0));
    let a = attempts.clone();
    let ok: String = runner
        .run("retry-ok", |ctx| async move {
            let aa = a.clone();
            ctx.step("flaky", move || {
                let c = aa.clone();
                async move {
                    if c.fetch_add(1, Ordering::SeqCst) < 2 {
                        Err(ForkstepError::Storage("transient 503".into()))
                    } else {
                        Ok("recovered".into())
                    }
                }
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(ok, "recovered");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);

    let err = runner
        .run("retry-fail", |ctx| async move {
            ctx.step("always-bad", || async {
                Err::<String, _>(ForkstepError::Storage("permanent boom".into()))
            })
            .await
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ERR_STEP_EXHAUSTED");
}

#[tokio::test]
async fn lease_fencing_and_expired_takeover() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(1_000));
    let runner_a = Runner::new(
        store.clone(),
        RunnerConfig {
            worker_id: "worker-a".into(),
            lease_ttl_ms: 30_000,
            ..Default::default()
        },
    )
    .with_clock(clock.clone());
    let runner_b = Runner::new(
        store,
        RunnerConfig {
            worker_id: "worker-b".into(),
            lease_ttl_ms: 30_000,
            ..Default::default()
        },
    )
    .with_clock(clock.clone());

    let sess_a = runner_a.start_session("leased-run").await.unwrap();
    let err = runner_b.start_session("leased-run").await.err().unwrap();
    assert_eq!(err.code(), "ERR_LEASE_HELD");

    // Advance past TTL -> worker-b can take over
    clock.advance(31_000);
    let mut sess_b = runner_b.start_session("leased-run").await.unwrap();
    sess_b.release_lease().await.unwrap();
    drop(sess_a);
}

#[tokio::test]
async fn sleep_signal_suspension_and_deterministic_clock_uuid() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(50_000));
    let runner = Runner::new(store, RunnerConfig::default()).with_clock(clock.clone());

    let wf = |r: Runner<MemoryStore>| async move {
        r.run("serverless-1", |ctx| async move {
            let t0 = ctx.now().await?;
            let id = ctx.uuid().await?;
            ctx.sleep("cooldown", 10_000).await?;
            let approved: bool = ctx.wait_for_signal("human-approval", None).await?;
            Ok((t0, id, approved))
        })
        .await
    };

    // First invocation suspends on sleep
    let err1 = wf(runner.clone()).await.unwrap_err();
    assert_eq!(err1.code(), "ERR_RUN_SUSPENDED");
    assert_eq!(runner.inspect("serverless-1").await.unwrap().status, RunStatus::Suspended);

    // Advance clock past wake time -> suspends on wait_for_signal
    clock.advance(10_500);
    let err2 = wf(runner.clone()).await.unwrap_err();
    assert_eq!(err2.code(), "ERR_RUN_SUSPENDED");

    // Deliver signal and resume -> completes with ORIGINAL recorded t0 & uuid!
    runner
        .signal("serverless-1", "human-approval", &true)
        .await
        .unwrap();
    let (t0, id, approved) = wf(runner.clone()).await.unwrap();
    assert_eq!(t0, 50_000);
    assert!(id.len() == 36 && id.chars().nth(14) == Some('7'));
    assert!(approved);

    let trace = runner.inspect("serverless-1").await.unwrap();
    assert_eq!(trace.status, RunStatus::Completed);
    assert!(trace.steps.iter().any(|s| s.kind == EventKind::SleepScheduled));
    assert!(trace.steps.iter().any(|s| s.kind == EventKind::SignalReceived));
}

#[tokio::test]
async fn lease_heartbeat_keeps_long_step_fenced() {
    let store = MemoryStore::new();
    let runner_a = Runner::new(
        store.clone(),
        RunnerConfig {
            worker_id: "worker-a".into(),
            lease_ttl_ms: 150,
            ..Default::default()
        },
    );
    let runner_b = Runner::new(
        store,
        RunnerConfig {
            worker_id: "worker-b".into(),
            lease_ttl_ms: 150,
            ..Default::default()
        },
    );

    let rb = runner_b.clone();
    let out: String = runner_a
        .run("hb-run", |ctx| async move {
            ctx.step("long-step", || {
                let r = rb.clone();
                async move {
                    // Sleep longer than lease_ttl_ms (150ms); background heartbeat renews every ~50ms
                    tokio::time::sleep(std::time::Duration::from_millis(260)).await;
                    let contested = r.start_session("hb-run").await.err().unwrap();
                    assert_eq!(contested.code(), "ERR_LEASE_HELD");
                    Ok("finished-safely".into())
                }
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(out, "finished-safely");
}

#[tokio::test]
async fn repeated_step_names_use_occurrence_index() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());
    let calls = Arc::new(AtomicU32::new(0));

    let run = |c: Arc<AtomicU32>, r: Runner<MemoryStore>| async move {
        r.run("repeat-run", |ctx| async move {
            let mut out = Vec::new();
            for i in 0..3 {
                let cc = c.clone();
                let v: String = ctx
                    .step("llm", move || {
                        let ccc = cc.clone();
                        async move {
                            ccc.fetch_add(1, Ordering::SeqCst);
                            Ok(format!("resp-{i}"))
                        }
                    })
                    .await?;
                out.push(v);
            }
            Ok(out)
        })
        .await
    };

    assert_eq!(run(calls.clone(), runner.clone()).await.unwrap(), vec!["resp-0", "resp-1", "resp-2"]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    // Replay returns exact sequence with 0 new invocations
    assert_eq!(run(calls.clone(), runner.clone()).await.unwrap(), vec!["resp-0", "resp-1", "resp-2"]);
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    let trace = runner.inspect("repeat-run").await.unwrap();
    let keys: Vec<&str> = trace
        .steps
        .iter()
        .filter(|s| s.kind == EventKind::StepCompleted)
        .map(|s| s.step_key.as_str())
        .collect();
    assert_eq!(keys, vec!["llm#0", "llm#1", "llm#2"]);
}

#[tokio::test]
async fn fork_by_seq_multilevel_dag_and_override_idempotency() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());
    let s1_calls = Arc::new(AtomicU32::new(0));
    let s1_c = s1_calls.clone();

    runner
        .run("root", |ctx| async move {
            let c = s1_c.clone();
            let _: String = ctx
                .step("s1", move || {
                    let cc = c.clone();
                    async move {
                        cc.fetch_add(1, Ordering::SeqCst);
                        Ok("r1".into())
                    }
                })
                .await?;
            let _: String = ctx.step("s2", || async { Ok("r2".into()) }).await?;
            let _: String = ctx.step("s3", || async { Ok("r3".into()) }).await?;
            Ok(())
        })
        .await
        .unwrap();

    // Fork by seq 2 (before s2) with override on s2#0
    let ov_cbor = to_canonical_cbor(&"override-r2".to_string()).unwrap();
    let h1 = runner
        .fork(
            "root",
            ForkOptions::from_seq(2, "branch-1").with_override_cbor("s2#0", ov_cbor),
        )
        .await
        .unwrap();
    assert_eq!(h1.fork_seq, 1);

    // Run branch-1 twice; override must NOT duplicate or re-execute s1
    for _ in 0..2 {
        let out: String = runner
            .run("branch-1", |ctx| async move {
                let a: String = ctx.step("s1", || async { Err::<String, _>(ForkstepError::Storage("no".into())) }).await?;
                let b: String = ctx.step("s2", || async { Err::<String, _>(ForkstepError::Storage("no".into())) }).await?;
                let c: String = ctx.step("s3", || async { Ok("b1-s3".into()) }).await?;
                Ok(format!("{a}|{b}|{c}"))
            })
            .await
            .unwrap();
        assert_eq!(out, "r1|override-r2|b1-s3");
    }

    // Third generation fork from branch-1 at s3
    runner
        .fork("branch-1", ForkOptions::from_name("s3", "branch-2"))
        .await
        .unwrap();
    let out2: String = runner
        .run("branch-2", |ctx| async move {
            let a: String = ctx.step("s1", || async { Err::<String, _>(ForkstepError::Storage("no".into())) }).await?;
            let b: String = ctx.step("s2", || async { Err::<String, _>(ForkstepError::Storage("no".into())) }).await?;
            let c: String = ctx.step("s3", || async { Ok("b2-s3".into()) }).await?;
            Ok(format!("{a}|{b}|{c}"))
        })
        .await
        .unwrap();
    assert_eq!(out2, "r1|override-r2|b2-s3");
    assert_eq!(s1_calls.load(Ordering::SeqCst), 1);

    let trace = runner.inspect("branch-2").await.unwrap();
    let ancestry_ids: Vec<&str> = trace.ancestry.iter().map(|a| a.run_id.as_str()).collect();
    assert_eq!(ancestry_ids, vec!["root", "branch-1", "branch-2"]);
}

#[tokio::test]
async fn fork_error_cases() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());

    assert_eq!(
        runner
            .fork("missing-run", ForkOptions::from_name("s1", "x"))
            .await
            .unwrap_err()
            .code(),
        "ERR_NOT_FOUND"
    );

    runner
        .run("src", |ctx| async move {
            let _: i32 = ctx.step("only-step", || async { Ok(1) }).await?;
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        runner
            .fork("src", ForkOptions::from_name("no-such-step", "x"))
            .await
            .unwrap_err()
            .code(),
        "ERR_NOT_FOUND"
    );

    runner
        .fork("src", ForkOptions::from_name("only-step", "dup"))
        .await
        .unwrap();
    assert_eq!(
        runner
            .fork("src", ForkOptions::from_name("only-step", "dup"))
            .await
            .unwrap_err()
            .code(),
        "ERR_LEASE_HELD"
    );
}

#[tokio::test]
async fn sleep_zero_duration_and_early_resume_idempotency() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(10_000));
    let runner = Runner::new(store, RunnerConfig::default()).with_clock(clock.clone());

    let wf = |r: Runner<MemoryStore>| async move {
        r.run("sleep-test", |ctx| async move {
            ctx.sleep("noop", 0).await?;
            ctx.sleep("wait-10s", 10_000).await?;
            Ok("awake")
        })
        .await
    };

    // First run suspends on wait-10s
    assert_eq!(wf(runner.clone()).await.unwrap_err().code(), "ERR_RUN_SUSPENDED");
    let count_after_first = runner
        .inspect("sleep-test")
        .await
        .unwrap()
        .steps
        .iter()
        .filter(|s| s.kind == EventKind::SleepScheduled && s.step_key == "wait-10s#0")
        .count();
    assert_eq!(count_after_first, 1);

    // Resume too early (only +4s) -> re-suspends without duplicating sleep_scheduled
    clock.advance(4_000);
    assert_eq!(wf(runner.clone()).await.unwrap_err().code(), "ERR_RUN_SUSPENDED");
    let count_after_early = runner
        .inspect("sleep-test")
        .await
        .unwrap()
        .steps
        .iter()
        .filter(|s| s.kind == EventKind::SleepScheduled && s.step_key == "wait-10s#0")
        .count();
    assert_eq!(count_after_early, 1);

    // Resume past wake_at_ms (+6s = 10s total) -> completes
    clock.advance(6_000);
    assert_eq!(wf(runner).await.unwrap(), "awake");
}

#[tokio::test]
async fn multiple_signals_fifo_and_missing_run() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());

    assert_eq!(
        runner.signal("unknown", "evt", &1).await.unwrap_err().code(),
        "ERR_NOT_FOUND"
    );

    let wf = |r: Runner<MemoryStore>| async move {
        r.run("fifo-sig", |ctx| async move {
            let first: String = ctx.wait_for_signal("msg", None).await?;
            let second: String = ctx.wait_for_signal("msg", None).await?;
            Ok((first, second))
        })
        .await
    };

    assert_eq!(wf(runner.clone()).await.unwrap_err().code(), "ERR_RUN_SUSPENDED");
    runner.signal("fifo-sig", "msg", &"one").await.unwrap();
    runner.signal("fifo-sig", "msg", &"two").await.unwrap();
    let (a, b) = wf(runner).await.unwrap();
    assert_eq!((a.as_str(), b.as_str()), ("one", "two"));
}

#[tokio::test]
async fn step_custom_retry_options_and_non_retryable_errors() {
    let store = MemoryStore::new();
    let runner = Runner::new(
        store,
        RunnerConfig {
            default_retry: RetryPolicy {
                max_attempts: 5,
                initial_ms: 1,
                backoff: 1.0,
                jitter: false,
            },
            ..Default::default()
        },
    );

    // Custom StepOptions capping attempts to 2
    let custom_attempts = Arc::new(AtomicU32::new(0));
    let ca = custom_attempts.clone();
    let err = runner
        .run("custom-retry", |ctx| async move {
            let c = ca.clone();
            ctx.step_with_options(
                "capped",
                StepOptions {
                    retry: Some(RetryPolicy {
                        max_attempts: 2,
                        initial_ms: 1,
                        backoff: 1.0,
                        jitter: false,
                    }),
                },
                move || {
                    let cc = c.clone();
                    async move {
                        cc.fetch_add(1, Ordering::SeqCst);
                        Err::<(), _>(ForkstepError::Storage("transient".into()))
                    }
                },
            )
            .await
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ERR_STEP_EXHAUSTED");
    assert_eq!(custom_attempts.load(Ordering::SeqCst), 2);

    // Non-retryable error (ERR_INVALID_ARGUMENT) stops on attempt 1
    let nr_attempts = Arc::new(AtomicU32::new(0));
    let na = nr_attempts.clone();
    let err2 = runner
        .run("non-retryable", |ctx| async move {
            let c = na.clone();
            ctx.step("bad-input", move || {
                let cc = c.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<(), _>(ForkstepError::InvalidArgument("bad schema".into()))
                }
            })
            .await
        })
        .await
        .unwrap_err();
    assert_eq!(err2.code(), "ERR_STEP_EXHAUSTED");
    assert_eq!(nr_attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn corrupt_tape_and_missing_blob_detection() {
    // 1. Corrupt .evt bytes surface ERR_CORRUPT_TAPE
    let store1 = MemoryStore::new();
    let head = RunHead::new("corrupt-evt", 1_000);
    store1.put_head_cas(&head, None).await.unwrap();
    store1
        .append_event("corrupt-evt", 1, b"NOT_AN_FSK1_EVENT".to_vec())
        .await
        .unwrap();
    let runner1 = Runner::new(store1, RunnerConfig::default());
    assert_eq!(
        runner1.inspect("corrupt-evt").await.unwrap_err().code(),
        "ERR_CORRUPT_TAPE"
    );

    // 2. Missing referenced blob surfaces ERR_CORRUPT_TAPE on replay
    let store2 = MemoryStore::new();
    let mut head2 = RunHead::new("missing-blob", 1_000);
    head2.latest_seq = 1;
    store2.put_head_cas(&head2, None).await.unwrap();
    let ev = StepEvent {
        seq: 1,
        step_key: "big#0".into(),
        kind: EventKind::StepCompleted,
        attempt: 1,
        started_at_ms: 1000,
        finished_at_ms: 1001,
        input_hash: None,
        payload: Some(EventPayload::BlobRef {
            hash: "f".repeat(64),
            raw_len: 32_768,
        }),
        error: None,
        wake_at_ms: None,
        signal_name: None,
        metrics: EventMetrics::default(),
    };
    store2
        .append_event("missing-blob", 1, encode_event(&ev, true).unwrap())
        .await
        .unwrap();
    let runner2 = Runner::new(store2, RunnerConfig::default());
    let err = runner2
        .run("missing-blob", |ctx| async move {
            let _: String = ctx.step("big", || async { Ok("x".into()) }).await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
}

#[tokio::test]
async fn ancestry_cycle_detection() {
    let store = MemoryStore::new();
    let mut a = RunHead::new("cycle-a", 1_000);
    a.parent = Some(ForkParent {
        run_id: "cycle-b".into(),
        fork_seq: 0,
    });
    let mut b = RunHead::new("cycle-b", 1_000);
    b.parent = Some(ForkParent {
        run_id: "cycle-a".into(),
        fork_seq: 0,
    });
    store.put_head_cas(&a, None).await.unwrap();
    store.put_head_cas(&b, None).await.unwrap();

    let runner = Runner::new(store, RunnerConfig::default());
    assert_eq!(
        runner.inspect("cycle-a").await.unwrap_err().code(),
        "ERR_CORRUPT_TAPE"
    );
}

#[tokio::test]
async fn clock_and_uuid_nondeterminism_checks() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());

    runner
        .run("det-clock", |ctx| async move {
            let _: i32 = ctx.step("step-first", || async { Ok(1) }).await?;
            Ok(())
        })
        .await
        .unwrap();

    let err_now = runner
        .run("det-clock", |ctx| async move {
            let _ = ctx.now().await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert_eq!(err_now.code(), "ERR_NONDETERMINISM");

    let err_uuid = runner
        .run("det-clock", |ctx| async move {
            let _ = ctx.uuid().await?;
            Ok(())
        })
        .await
        .unwrap_err();
    assert_eq!(err_uuid.code(), "ERR_NONDETERMINISM");
}

#[tokio::test]
async fn wait_for_signal_timeout_triggers_error_and_in_time_succeeds() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(10_000));
    let runner = Runner::new(store, RunnerConfig::default()).with_clock(clock.clone());

    let wf = |run_id: &'static str, r: Runner<MemoryStore>| async move {
        r.run(run_id, |ctx| async move {
            let val: String = ctx.wait_for_signal("approval", Some(5_000)).await?;
            Ok(val)
        })
        .await
    };

    // 1. Timeout path
    assert_eq!(wf("sig-timeout", runner.clone()).await.unwrap_err().code(), "ERR_RUN_SUSPENDED");
    assert_eq!(runner.list_due_runs(10).await.unwrap(), Vec::<String>::new());

    clock.advance(5_000);
    assert_eq!(runner.list_due_runs(10).await.unwrap(), vec!["sig-timeout"]);
    let err = wf("sig-timeout", runner.clone()).await.unwrap_err();
    assert_eq!(err.code(), "ERR_SIGNAL_TIMEOUT");

    // 2. Signal delivered before deadline succeeds
    clock.set(20_000);
    assert_eq!(wf("sig-ok", runner.clone()).await.unwrap_err().code(), "ERR_RUN_SUSPENDED");
    clock.advance(2_000);
    runner.signal("sig-ok", "approval", &"approved").await.unwrap();
    assert_eq!(wf("sig-ok", runner).await.unwrap(), "approved");
}

#[tokio::test]
async fn wake_index_and_poller_wakes_due_runs() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(1_000));
    let runner = Runner::new(store, RunnerConfig::default()).with_clock(clock.clone());

    let _ = runner.run("due-a", |ctx| async move { ctx.sleep("s", 2_000).await }).await;
    let _ = runner.run("due-b", |ctx| async move { ctx.sleep("s", 5_000).await }).await;
    let _ = runner.run("sig-c", |ctx| async move {
        let _: i32 = ctx.wait_for_signal("go", None).await?;
        Ok(())
    }).await;

    // Delivering signal puts sig-c into wake index immediately
    runner.signal("sig-c", "go", &42).await.unwrap();
    clock.advance(2_500);

    let poller = WakePoller::new(runner.clone(), 10);
    let woken = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let w = woken.clone();
    let report = poller
        .poll_once(move |rid| {
            let ww = w.clone();
            async move {
                ww.lock().await.push(rid);
                Ok(())
            }
        })
        .await
        .unwrap();
    assert!(report.failed.is_empty());
    assert!(report.dispatched.contains(&"sig-c".to_string()));
    assert!(report.dispatched.contains(&"due-a".to_string()));
    assert!(!report.dispatched.contains(&"due-b".to_string()));
}

#[tokio::test]
async fn wake_poller_isolates_failures_defers_bad_run_and_reports_ticks() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(10_000));
    let runner = Runner::new(store, RunnerConfig::default()).with_clock(clock.clone());

    let _ = runner.run("bad-run", |ctx| async move { ctx.sleep("w", 100).await }).await;
    clock.advance(500);
    let _ = runner.run("good-run", |ctx| async move { ctx.sleep("w", 100).await }).await;
    clock.advance(500);

    // 1. poll_once with batch_limit=10 processes BOTH even when bad-run fails
    let poller_all = WakePoller::new(runner.clone(), 10).with_retry_backoff_ms(None);
    let rep = poller_all
        .poll_once(|rid| async move {
            if rid == "bad-run" {
                Err(ForkstepError::Storage("boom".into()))
            } else {
                Ok(())
            }
        })
        .await
        .unwrap();
    assert_eq!(rep.failed.len(), 1);
    assert_eq!(rep.failed[0].0, "bad-run");
    assert_eq!(rep.dispatched, vec!["good-run".to_string()]);

    // 2. With batch_limit=1 and backoff, failing bad-run is deferred so tick 2 dispatches good-run!
    let poller_one = WakePoller::new(runner.clone(), 1).with_retry_backoff_ms(Some(60_000));
    let r1 = poller_one
        .poll_once(|rid| async move {
            if rid == "bad-run" {
                Err(ForkstepError::Storage("still broken".into()))
            } else {
                Ok(())
            }
        })
        .await
        .unwrap();
    assert_eq!(r1.failed.len(), 1);
    assert_eq!(r1.failed[0].0, "bad-run");

    let r2 = poller_one.poll_once(|_| async { Ok(()) }).await.unwrap();
    assert!(r2.failed.is_empty());
    assert_eq!(r2.dispatched, vec!["good-run".to_string()]);

    // 3. run_loop surfaces tick results to on_tick instead of silently swallowing errors
    clock.advance(120_000);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let seen_fail = Arc::new(AtomicBool::new(false));
    let sf = seen_fail.clone();
    let tx_opt = Arc::new(tokio::sync::Mutex::new(Some(tx)));
    let tx_c = tx_opt.clone();
    WakePoller::new(runner, 10)
        .run_loop(
            std::time::Duration::from_millis(5),
            rx,
            |_| async { Err(ForkstepError::Storage("tick-err".into())) },
            move |tick_res| {
                if let Ok(r) = tick_res {
                    if !r.failed.is_empty() {
                        sf.store(true, Ordering::SeqCst);
                        if let Ok(mut guard) = tx_c.try_lock() {
                            if let Some(s) = guard.take() {
                                let _ = s.send(());
                            }
                        }
                    }
                }
            },
        )
        .await
        .unwrap();
    assert!(seen_fail.load(Ordering::SeqCst));
}

#[tokio::test]
async fn lifecycle_cancel_delete_retention_and_blob_gc() {
    let store = MemoryStore::new();
    let clock = Arc::new(MockClock::new(100_000));
    let runner = Runner::new(store.clone(), RunnerConfig::default()).with_clock(clock.clone());

    // Parent run with >16 KiB blob
    let big_parent = "P".repeat(24_000);
    let bp = big_parent.clone();
    let _: String = runner
        .run("parent", |ctx| async move {
            let b = bp.clone();
            ctx.step("big", move || {
                let bb = b.clone();
                async move { Ok(bb) }
            })
            .await
        })
        .await
        .unwrap();

    // Child fork referencing parent
    runner.fork("parent", ForkOptions::from_name("big", "child")).await.unwrap();
    // Deleting parent without force fails
    assert_eq!(runner.delete("parent", false).await.unwrap_err().code(), "ERR_INVALID_ARGUMENT");

    // Cancel a suspended run and verify resume rejects with ERR_RUN_CANCELLED
    let _ = runner.run("to-cancel", |ctx| async move { ctx.sleep("w", 99_000).await }).await;
    runner.cancel("to-cancel", Some("user aborted")).await.unwrap();
    let cancel_err = runner.run("to-cancel", |ctx| async move { ctx.sleep("w", 99_000).await }).await.unwrap_err();
    assert_eq!(cancel_err.code(), "ERR_RUN_CANCELLED");

    // Create old run with orphan blob after pruning
    let orphan_blob = "O".repeat(24_000);
    let ob = orphan_blob.clone();
    let _: String = runner
        .run("expired-leaf", |ctx| async move {
            let b = ob.clone();
            ctx.step("big", move || {
                let bb = b.clone();
                async move { Ok(bb) }
            })
            .await
        })
        .await
        .unwrap();

    clock.advance(50_000);
    // Keep "child" fresh so "parent" is protected by retention!
    runner.run("child", |ctx| async move {
        let _: String = ctx.step("big", || async { Ok("child-val".into()) }).await?;
        Ok(())
    }).await.unwrap();

    let prune = runner
        .prune_runs(RetentionPolicy {
            older_than_ms: 10_000,
            statuses: vec![RunStatus::Completed, RunStatus::Cancelled],
        })
        .await
        .unwrap();
    assert!(prune.deleted_runs.contains(&"expired-leaf".to_string()));
    assert!(prune.deleted_runs.contains(&"to-cancel".to_string()));
    assert!(prune.skipped_with_children.contains(&"parent".to_string()));

    // Default grace period protects recent unreferenced blobs
    let gc_grace = runner.gc_blobs().await.unwrap();
    assert_eq!(gc_grace.deleted_blobs.len(), 0);
    assert_eq!(gc_grace.skipped_recent_blobs, 1);
    assert_eq!(gc_grace.retained_blobs, 1);

    // Explicit min_age_ms = 0 deletes the orphan blob immediately
    let gc = runner.gc_blobs_with_grace(0).await.unwrap();
    assert_eq!(gc.deleted_blobs.len(), 1);
    assert_eq!(gc.retained_blobs, 1);
    assert_eq!(gc.skipped_recent_blobs, 0);
}

#[tokio::test]
async fn blob_gc_grace_period_and_corrupt_event_aborts_safely() {
    let store = MemoryStore::new();
    let runner = Runner::new(store.clone(), RunnerConfig::default());

    // Upload a fresh unreferenced blob (simulating in-flight put_blob before append_event)
    let raw = vec![0x42u8; 20_000];
    let (hash, comp) = forkstep_core::encode_blob(&raw).unwrap();
    store.put_blob(&hash, raw.len() as u64, comp).await.unwrap();

    // Default gc_blobs skips the fresh blob because it is within the 10-min grace period
    let rep_grace = runner.gc_blobs().await.unwrap();
    assert!(rep_grace.deleted_blobs.is_empty());
    assert_eq!(rep_grace.skipped_recent_blobs, 1);
    assert!(store.get_blob(&hash).await.unwrap().is_some());

    // Inject a run with a corrupt/undecodable event frame
    let head = RunHead::new("corrupt-run", 1_000);
    store.put_head_cas(&head, None).await.unwrap();
    store
        .append_event("corrupt-run", 1, b"NOT_A_VALID_FSK1_EVENT".to_vec())
        .await
        .unwrap();

    // Even with min_age_ms = 0, GC MUST abort with ERR_CORRUPT_TAPE and delete ZERO blobs!
    let err = runner.gc_blobs_with_grace(0).await.unwrap_err();
    assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
    assert!(store.get_blob(&hash).await.unwrap().is_some());
}

#[tokio::test]
async fn parallel_steps_concurrent_execution_and_partial_crash_recovery() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());
    let b1_calls = Arc::new(AtomicU32::new(0));
    let b2_calls = Arc::new(AtomicU32::new(0));
    let fail_b2 = Arc::new(AtomicBool::new(true));

    let run_wf = |c1: Arc<AtomicU32>, c2: Arc<AtomicU32>, f2: Arc<AtomicBool>, r: Runner<MemoryStore>| async move {
        r.run("par-1", |ctx| async move {
            let res = ctx
                .parallel::<String>(
                    "fanout",
                    vec![
                        (
                            "docs",
                            Box::pin({
                                let cc = c1.clone();
                                async move {
                                    cc.fetch_add(1, Ordering::SeqCst);
                                    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                                    Ok("docs-ok".into())
                                }
                            }),
                        ),
                        (
                            "metrics",
                            Box::pin({
                                let cc = c2.clone();
                                let ff = f2.clone();
                                async move {
                                    cc.fetch_add(1, Ordering::SeqCst);
                                    if ff.swap(false, Ordering::SeqCst) {
                                        return Err(ForkstepError::Storage("b2 transient crash".into()));
                                    }
                                    Ok("metrics-ok".into())
                                }
                            }),
                        ),
                    ],
                )
                .await?;
            Ok(res)
        })
        .await
    };

    // First run: "docs" completes & commits, "metrics" fails
    assert!(run_wf(b1_calls.clone(), b2_calls.clone(), fail_b2.clone(), runner.clone()).await.is_err());
    assert_eq!(b1_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b2_calls.load(Ordering::SeqCst), 1);

    // Resume: "docs" replays with ZERO re-execution; only "metrics" runs!
    let out = run_wf(b1_calls.clone(), b2_calls.clone(), fail_b2.clone(), runner).await.unwrap();
    assert_eq!(out["docs"], "docs-ok");
    assert_eq!(out["metrics"], "metrics-ok");
    assert_eq!(b1_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b2_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn workflow_versioning_replays_legacy_v0_and_runs_new_v1() {
    let store = MemoryStore::new();
    let runner = Runner::new(store, RunnerConfig::default());

    // 1. Legacy run recorded BEFORE version marker existed
    runner
        .run("legacy-run", |ctx| async move {
            let _: String = ctx.step("old-step", || async { Ok("legacy".into()) }).await?;
            Ok(())
        })
        .await
        .unwrap();

    // New code with ctx.version("prompt-upgrade", 0, 1) replays legacy run as v0!
    let legacy_ver = runner
        .run("legacy-run", |ctx| async move {
            let v = ctx.version("prompt-upgrade", 0, 1).await?;
            if v == 0 {
                let s: String = ctx.step("old-step", || async { Err::<String, _>(ForkstepError::Storage("no".into())) }).await?;
                assert_eq!(s, "legacy");
            } else {
                let _: String = ctx.step("new-step", || async { Ok("new".into()) }).await?;
            }
            Ok(v)
        })
        .await
        .unwrap();
    assert_eq!(legacy_ver, 0);

    // 2. Fresh run executes v1 and persists VersionMarker
    let fresh_ver = runner
        .run("fresh-run", |ctx| async move {
            let v = ctx.version("prompt-upgrade", 0, 1).await?;
            if v == 1 {
                let _: String = ctx.step("new-step", || async { Ok("new".into()) }).await?;
            }
            Ok(v)
        })
        .await
        .unwrap();
    assert_eq!(fresh_ver, 1);
}

#[tokio::test]
async fn privacy_encryption_key_rotation_and_field_redaction() {
    let store = MemoryStore::new();
    let k1 = KeyRing::from_hex("k1", &"aa".repeat(32)).unwrap();
    let runner_k1 = Runner::new(
        store.clone(),
        RunnerConfig {
            encryption: Some(k1),
            redaction: Some(RedactionPolicy::from_fields(["api_key"])),
            ..Default::default()
        },
    );

    let secret_payload = serde_json::json!({ "answer": "42", "api_key": "sk-super-secret" });
    let sp1 = secret_payload.clone();
    let out: serde_json::Value = runner_k1
        .run("priv-1", |ctx| async move {
            let p = sp1.clone();
            ctx.step("llm", move || {
                let pp = p.clone();
                async move { Ok(pp) }
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(out["answer"], "42");
    // Live execution MUST return the redacted value so live == replay deterministically!
    assert_eq!(out["api_key"], "[REDACTED]");

    // Verify decoded StepCompleted payload is FSE1-encrypted with neither secret nor answer in plaintext!
    let raw_events = store.load_events("priv-1", None).await.unwrap();
    let llm_ev = raw_events
        .iter()
        .map(|raw| forkstep_core::decode_event(raw).unwrap())
        .find(|ev| ev.step_key == "llm#0" && ev.kind == forkstep_core::EventKind::StepCompleted)
        .expect("missing llm#0 StepCompleted event");
    let raw_payload = match llm_ev.payload.expect("missing payload") {
        forkstep_core::EventPayload::InlineCbor { bytes } => bytes,
        other => panic!("expected InlineCbor encrypted payload, got {other:?}"),
    };
    assert!(raw_payload.starts_with(b"FSE1"));
    let as_lossy = String::from_utf8_lossy(&raw_payload);
    assert!(!as_lossy.contains("sk-super-secret"));
    assert!(!as_lossy.contains("42"));

    // Key rotation: k2 ring retaining k1 can decrypt & replay, returning redacted api_key!
    let k2_rotated = KeyRing::from_hex("k2", &"bb".repeat(32))
        .unwrap()
        .with_key_hex("k1", &"aa".repeat(32))
        .unwrap();
    let runner_k2 = Runner::new(
        store.clone(),
        RunnerConfig {
            encryption: Some(k2_rotated),
            ..Default::default()
        },
    );
    let replayed: serde_json::Value = runner_k2
        .run("priv-1", |ctx| async move {
            ctx.step("llm", || async {
                Err::<serde_json::Value, _>(ForkstepError::Storage("must replay".into()))
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(replayed["answer"], "42");
    assert_eq!(replayed["api_key"], "[REDACTED]");
    assert_eq!(out, replayed);

    // Encryption WITHOUT redaction preserves secrets identically across live and replay!
    let enc_only = Runner::new(
        store.clone(),
        RunnerConfig {
            encryption: Some(KeyRing::from_hex("k1", &"aa".repeat(32)).unwrap()),
            ..Default::default()
        },
    );
    let sp2 = secret_payload.clone();
    let live_enc: serde_json::Value = enc_only
        .run("priv-enc-only", |ctx| async move {
            let p = sp2.clone();
            ctx.step("llm", move || {
                let pp = p.clone();
                async move { Ok(pp) }
            })
            .await
        })
        .await
        .unwrap();
    let replay_enc: serde_json::Value = enc_only
        .run("priv-enc-only", |ctx| async move {
            ctx.step("llm", || async {
                Err::<serde_json::Value, _>(ForkstepError::Storage("must replay".into()))
            })
            .await
        })
        .await
        .unwrap();
    assert_eq!(live_enc["api_key"], "sk-super-secret");
    assert_eq!(replay_enc["api_key"], "sk-super-secret");
    assert_eq!(live_enc, replay_enc);
}
