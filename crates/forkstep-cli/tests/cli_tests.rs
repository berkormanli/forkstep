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
