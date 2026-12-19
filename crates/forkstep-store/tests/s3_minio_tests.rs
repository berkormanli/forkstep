#![cfg(feature = "s3")]

use std::sync::Arc;

use forkstep_core::{encode_blob, encode_event, EventKind, EventMetrics, EventPayload, RunHead};
use forkstep_store::{S3Store, TapeStore};
use tokio::sync::Barrier;

async fn run_s3_concurrency_crash_and_gc(store: S3Store) {
    store.ensure_format_metadata().await.unwrap();

    // 1. 8-worker CAS race to create the same run_id — EXACTLY ONE must win!
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for worker in 0..8usize {
        let s = store.clone();
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            let mut h = RunHead::new("race-run", 1_000);
            h.lease = Some(forkstep_core::RunLease {
                owner_id: format!("worker-{worker}"),
                expires_at_ms: 60_000,
            });
            b.wait().await;
            s.put_head_cas(&h, None).await
        }));
    }
    let mut winners = 0usize;
    let mut lease_errors = 0usize;
    for h in handles {
        match h.await.unwrap() {
            Ok(_) => winners += 1,
            Err(e) => {
                assert_eq!(e.code(), "ERR_LEASE_HELD");
                lease_errors += 1;
            }
        }
    }
    assert_eq!(winners, 1, "exactly one worker must win CAS creation");
    assert_eq!(lease_errors, 7);

    // 2. Wake index ordering & limit without scanning runs/
    store.put_wake_entry(3000, "w-late").await.unwrap();
    store.put_wake_entry(1000, "w-early").await.unwrap();
    store.put_wake_entry(2000, "w-mid").await.unwrap();
    assert_eq!(
        store.list_due_runs(2500, 10).await.unwrap(),
        vec!["w-early".to_string(), "w-mid".to_string()]
    );
    assert_eq!(
        store.list_due_runs(5000, 2).await.unwrap(),
        vec!["w-early".to_string(), "w-mid".to_string()]
    );

    // 3. Simulated mid-run append + blob + delete lifecycle cleanup
    let (h, z) = encode_blob(&vec![0xCDu8; 20_000]).unwrap();
    store.put_blob(&h, 20_000, z).await.unwrap();
    let ev = forkstep_core::StepEvent {
        seq: 1,
        step_key: "s1#0".into(),
        kind: EventKind::StepCompleted,
        attempt: 1,
        started_at_ms: 1000,
        finished_at_ms: 1010,
        input_hash: None,
        payload: Some(EventPayload::BlobRef {
            hash: h.clone(),
            raw_len: 20_000,
        }),
        error: None,
        wake_at_ms: None,
        signal_name: None,
        metrics: EventMetrics::default(),
    };
    store
        .append_event("race-run", 1, encode_event(&ev, true).unwrap())
        .await
        .unwrap();
    assert_eq!(store.load_events("race-run", None).await.unwrap().len(), 1);
    assert!(store.list_blobs().await.unwrap().contains(&h));

    store.delete_run("race-run").await.unwrap();
    store.delete_blob(&h).await.unwrap();
    store.delete_wake_entry(1000, "w-early").await.unwrap();
    store.delete_wake_entry(2000, "w-mid").await.unwrap();
    store.delete_wake_entry(3000, "w-late").await.unwrap();
    assert!(store.get_head("race-run").await.unwrap().is_none());
    assert!(store.get_blob(&h).await.unwrap().is_none());
}

#[tokio::test]
async fn s3_inmemory_concurrency_crash_and_gc() {
    let mem = Arc::new(object_store::memory::InMemory::new());
    let store = S3Store::new(mem, "ci-test");
    run_s3_concurrency_crash_and_gc(store).await;
}

#[tokio::test]
async fn minio_live_concurrency_crash_and_gc() {
    let Ok(uri) = std::env::var("FORKSTEP_S3_TEST_URI") else {
        eprintln!("skipping live MinIO test (set FORKSTEP_S3_TEST_URI to enable)");
        return;
    };
    let store = S3Store::from_uri(&uri).expect("invalid FORKSTEP_S3_TEST_URI");
    run_s3_concurrency_crash_and_gc(store).await;
}
