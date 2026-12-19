#![cfg(feature = "postgres")]

use std::sync::Arc;

use forkstep_core::RunHead;
use forkstep_store::{PostgresStore, TapeStore};
use tokio::sync::Barrier;

#[tokio::test]
async fn postgres_live_conformance_and_concurrency() {
    let Ok(uri) = std::env::var("FORKSTEP_POSTGRES_URL") else {
        eprintln!("skipping live Postgres test (set FORKSTEP_POSTGRES_URL to enable)");
        return;
    };
    let store = PostgresStore::connect(&uri).await.expect("connect postgres");
    let run_id = format!("pg-race-{}", std::process::id());
    let _ = store.delete_run(&run_id).await;

    // 8-worker CAS race — exactly one wins
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for w in 0..8usize {
        let s = store.clone();
        let b = barrier.clone();
        let rid = run_id.clone();
        handles.push(tokio::spawn(async move {
            let mut h = RunHead::new(&rid, 1_000);
            h.lease = Some(forkstep_core::RunLease {
                owner_id: format!("pg-w-{w}"),
                expires_at_ms: 60_000,
            });
            b.wait().await;
            s.put_head_cas(&h, None).await
        }));
    }
    let mut wins = 0usize;
    for h in handles {
        if h.await.unwrap().is_ok() {
            wins += 1;
        }
    }
    assert_eq!(wins, 1);

    // Wake index + cleanup
    store.put_wake_entry(500, &run_id).await.unwrap();
    let due = store.list_due_runs(1000, 100).await.unwrap();
    assert!(due.contains(&run_id));
    store.delete_run(&run_id).await.unwrap();
    assert!(store.get_head(&run_id).await.unwrap().is_none());
}
