use std::process::Command;

use forkstep_engine::{ForkOptions, Runner, RunnerConfig};
use forkstep_store::SqliteStore;
use serde_json::Value;

#[tokio::test]
async fn cli_list_inspect_and_error_exit_codes() {
    let db_path = std::env::temp_dir().join(format!(
        "forkstep-cli-bin-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&db_path);
    let db_str = db_path.to_string_lossy().to_string();

    {
        let store = SqliteStore::open(&db_path).unwrap();
        let runner = Runner::new(store, RunnerConfig::default());
        runner
            .run("root-cli", |ctx| async move {
                let _: String = ctx.step("fetch", || async { Ok("docs".into()) }).await?;
                ctx.record_metric("tokens_in", 321.0).await;
                let _: String = ctx.step("summarize", || async { Ok("sum-v1".into()) }).await?;
                Ok(())
            })
            .await
            .unwrap();
        runner
            .fork("root-cli", ForkOptions::from_name("summarize", "fork-cli"))
            .await
            .unwrap();
        runner
            .run("fork-cli", |ctx| async move {
                let _: String = ctx.step("fetch", || async { Ok("unused".into()) }).await?;
                let _: String = ctx.step("summarize", || async { Ok("sum-v2".into()) }).await?;
                Ok(())
            })
            .await
            .unwrap();
    }

    let bin = env!("CARGO_BIN_EXE_forkstep");

    // 1. `list` text
    let out = Command::new(bin)
        .args(["list", "--store", &db_str])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("root-cli") && stdout.contains("fork-cli"));

    // 2. `list --json`
    let out_j = Command::new(bin)
        .args(["list", "--store", &db_str, "--json"])
        .output()
        .unwrap();
    assert!(out_j.status.success());
    let arr: Value = serde_json::from_slice(&out_j.stdout).unwrap();
    assert_eq!(arr.as_array().unwrap().len(), 2);

    // 3. `inspect` ASCII
    let insp = Command::new(bin)
        .args(["inspect", "fork-cli", "--store", &db_str])
        .output()
        .unwrap();
    assert!(insp.status.success());
    let insp_txt = String::from_utf8_lossy(&insp.stdout);
    assert!(insp_txt.contains("root-cli"));
    assert!(insp_txt.contains("fork-cli"));
    assert!(insp_txt.contains("Ancestry DAG:"));

    // 4. `inspect --json`
    let insp_j = Command::new(bin)
        .args(["inspect", "root-cli", "--store", &db_str, "--json"])
        .output()
        .unwrap();
    assert!(insp_j.status.success());
    let trace: Value = serde_json::from_slice(&insp_j.stdout).unwrap();
    assert_eq!(trace["run_id"], "root-cli");
    assert_eq!(trace["status"], "completed");

    // 5. Missing run exits non-zero
    let missing = Command::new(bin)
        .args(["inspect", "does-not-exist", "--store", &db_str])
        .output()
        .unwrap();
    assert!(!missing.status.success());

    // 6. Unknown subcommand exits non-zero
    let bad_cmd = Command::new(bin)
        .args(["bogus", "--store", &db_str])
        .output()
        .unwrap();
    assert!(!bad_cmd.status.success());

    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{db_str}{suffix}"));
    }
}

#[tokio::test]
async fn cli_due_cancel_delete_and_gc() {
    let db_path = std::env::temp_dir().join(format!(
        "forkstep-cli-lifecycle-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&db_path);
    let db_str = db_path.to_string_lossy().to_string();

    {
        let store = SqliteStore::open(&db_path).unwrap();
        let runner = Runner::new(store, RunnerConfig::default());

        // Create a run with a large blob payload
        let big = "X".repeat(32_768);
        runner
            .run("blob-run", move |ctx| {
                let b = big.clone();
                async move {
                    let _: String = ctx
                        .step("big", || {
                            let val = b.clone();
                            async move { Ok(val) }
                        })
                        .await?;
                    Ok(())
                }
            })
            .await
            .unwrap();

        // Create a suspended run waiting for a signal, then signal it so it's due
        let _ = runner
            .run("wait-run", |ctx| async move {
                let _: String = ctx.wait_for_signal("go", None).await?;
                Ok(())
            })
            .await;
        runner.signal("wait-run", "go", &"now").await.unwrap();
    }

    let bin = env!("CARGO_BIN_EXE_forkstep");

    // 1. `due --json` includes wait-run
    let due_out = Command::new(bin)
        .args(["due", "--store", &db_str, "--limit", "50", "--json"])
        .output()
        .unwrap();
    assert!(due_out.status.success());
    let due: Value = serde_json::from_slice(&due_out.stdout).unwrap();
    assert!(due.as_array().unwrap().iter().any(|v| v == "wait-run"));

    // 2. `cancel wait-run --reason test`
    let cancel_out = Command::new(bin)
        .args(["cancel", "wait-run", "--store", &db_str, "--reason", "cli-test"])
        .output()
        .unwrap();
    assert!(cancel_out.status.success());

    let insp_out = Command::new(bin)
        .args(["inspect", "wait-run", "--store", &db_str, "--json"])
        .output()
        .unwrap();
    assert!(insp_out.status.success());
    let trace: Value = serde_json::from_slice(&insp_out.stdout).unwrap();
    assert_eq!(trace["status"], "cancelled");

    // 3. `delete blob-run` and `gc --json`
    let del_out = Command::new(bin)
        .args(["delete", "blob-run", "--store", &db_str])
        .output()
        .unwrap();
    assert!(del_out.status.success());

    let gc_out = Command::new(bin)
        .args(["gc", "--store", &db_str, "--min-age-ms", "0", "--json"])
        .output()
        .unwrap();
    assert!(gc_out.status.success());
    let gc: Value = serde_json::from_slice(&gc_out.stdout).unwrap();
    assert!(!gc["deleted_blobs"].as_array().unwrap().is_empty());

    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{db_str}{suffix}"));
    }
}
