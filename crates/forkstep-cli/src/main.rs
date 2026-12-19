use std::env;
use std::process::ExitCode;

use forkstep_engine::{RunTrace, Runner, RunnerConfig, DEFAULT_BLOB_GC_MIN_AGE_MS};
use forkstep_store::{PostgresStore, S3Store, SqliteStore};

fn usage() {
    eprintln!(
        "forkstep — Durable execution & time-travel replay inspector\n\n\
         USAGE:\n\
         \tforkstep inspect <run_id> --store <path|s3://...|postgres://...> [--json]\n\
         \tforkstep list --store <path|s3://...|postgres://...> [--json]\n\
         \tforkstep due --store <path|s3://...|postgres://...> [--limit N] [--json]\n\
         \tforkstep cancel <run_id> --store <path|s3://...|postgres://...> [--reason TEXT]\n\
         \tforkstep delete <run_id> --store <path|s3://...|postgres://...> [--force]\n\
         \tforkstep gc --store <path|s3://...|postgres://...> [--min-age-ms N] [--json]\n"
    );
}

fn render_ascii_trace(trace: &RunTrace) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "Run: {}  [status={:?}]  latest_seq={}  total_duration={}ms\n",
        trace.run_id, trace.status, trace.latest_seq, trace.total_duration_ms
    ));
    out.push_str("\nAncestry DAG:\n");
    for (idx, link) in trace.ancestry.iter().enumerate() {
        let indent = "  ".repeat(idx);
        let connector = if idx == 0 { "●" } else { "└─↳" };
        let fork_info = match link.fork_seq {
            Some(seq) => format!(" (forked @ seq {seq}, {} events)", link.event_count),
            None => format!(" (tip, {} events)", link.event_count),
        };
        out.push_str(&format!("{indent}{connector} {}{fork_info}\n", link.run_id));
    }

    out.push_str("\nTimeline:\n");
    for step in &trace.steps {
        let origin = if step.source_run_id == trace.run_id {
            "self".to_string()
        } else {
            format!("parent:{}", step.source_run_id)
        };
        let payload = match (&step.payload_kind, step.payload_bytes) {
            (Some(kind), Some(bytes)) => format!(" [{kind} {bytes}B]"),
            _ => String::new(),
        };
        let metrics = if step.metrics.is_empty() {
            String::new()
        } else {
            let parts: Vec<String> = step
                .metrics
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            format!(" {{{}}}", parts.join(", "))
        };
        out.push_str(&format!(
            "  #{:<3} {:<24} {:<15} {:>5}ms  ({}){payload}{metrics}\n",
            step.seq,
            step.step_key,
            step.kind.as_str(),
            step.duration_ms,
            origin
        ));
    }
    out
}

async fn run_cmd(args: &[String]) -> Result<(), String> {
    if args.is_empty() {
        usage();
        return Ok(());
    }

    let cmd = args[0].as_str();
    let mut store_uri = "./runs.db".to_string();
    let mut json_mode = false;
    let mut force = false;
    let mut reason: Option<String> = None;
    let mut limit: usize = 100;
    let mut min_age_ms: i64 = DEFAULT_BLOB_GC_MIN_AGE_MS;
    let mut positional: Vec<String> = Vec::new();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--store" | "-s" => {
                i += 1;
                if i >= args.len() {
                    return Err("--store requires a value".into());
                }
                store_uri = args[i].clone();
            }
            "--reason" => {
                i += 1;
                if i >= args.len() {
                    return Err("--reason requires a value".into());
                }
                reason = Some(args[i].clone());
            }
            "--limit" => {
                i += 1;
                if i >= args.len() {
                    return Err("--limit requires a value".into());
                }
                limit = args[i].parse().map_err(|_| "--limit must be a positive integer".to_string())?;
            }
            "--min-age-ms" => {
                i += 1;
                if i >= args.len() {
                    return Err("--min-age-ms requires a value".into());
                }
                min_age_ms = args[i]
                    .parse()
                    .map_err(|_| "--min-age-ms must be a non-negative integer".to_string())?;
            }
            "--force" => force = true,
            "--json" => json_mode = true,
            "--help" | "-h" => {
                usage();
                return Ok(());
            }
            other => positional.push(other.to_string()),
        }
        i += 1;
    }

    if store_uri.starts_with("s3://") {
        let store = S3Store::from_uri(&store_uri).map_err(|e| e.to_string())?;
        let runner = Runner::new(store, RunnerConfig::default());
        exec_with_runner(cmd, &positional, json_mode, force, reason.as_deref(), limit, min_age_ms, &runner).await
    } else if store_uri.starts_with("postgres://") || store_uri.starts_with("postgresql://") {
        let store = PostgresStore::connect(&store_uri).await.map_err(|e| e.to_string())?;
        let runner = Runner::new(store, RunnerConfig::default());
        exec_with_runner(cmd, &positional, json_mode, force, reason.as_deref(), limit, min_age_ms, &runner).await
    } else {
        let store = SqliteStore::open(&store_uri).map_err(|e| e.to_string())?;
        let runner = Runner::new(store, RunnerConfig::default());
        exec_with_runner(cmd, &positional, json_mode, force, reason.as_deref(), limit, min_age_ms, &runner).await
    }
}

#[allow(clippy::too_many_arguments)]
async fn exec_with_runner<S: forkstep_store::TapeStore + 'static>(
    cmd: &str,
    positional: &[String],
    json_mode: bool,
    force: bool,
    reason: Option<&str>,
    limit: usize,
    min_age_ms: i64,
    runner: &Runner<S>,
) -> Result<(), String> {
    match cmd {
        "inspect" => {
            let run_id = positional
                .first()
                .ok_or_else(|| "usage: forkstep inspect <run_id> --store <path> [--json]".to_string())?;
            let trace = runner.inspect(run_id).await.map_err(|e| e.to_string())?;
            if json_mode {
                let s = serde_json::to_string_pretty(&trace).map_err(|e| e.to_string())?;
                println!("{s}");
            } else {
                print!("{}", render_ascii_trace(&trace));
            }
            Ok(())
        }
        "list" => {
            let runs = runner.list_runs().await.map_err(|e| e.to_string())?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&runs).unwrap());
            } else {
                for r in runs {
                    println!("{r}");
                }
            }
            Ok(())
        }
        "due" => {
            let runs = runner.list_due_runs(limit).await.map_err(|e| e.to_string())?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&runs).unwrap());
            } else {
                for r in runs {
                    println!("{r}");
                }
            }
            Ok(())
        }
        "cancel" => {
            let run_id = positional
                .first()
                .ok_or_else(|| "usage: forkstep cancel <run_id> --store <path> [--reason TEXT]".to_string())?;
            runner.cancel(run_id, reason).await.map_err(|e| e.to_string())?;
            println!("cancelled {run_id}");
            Ok(())
        }
        "delete" => {
            let run_id = positional
                .first()
                .ok_or_else(|| "usage: forkstep delete <run_id> --store <path> [--force]".to_string())?;
            runner.delete(run_id, force).await.map_err(|e| e.to_string())?;
            println!("deleted {run_id}");
            Ok(())
        }
        "gc" => {
            let report = runner
                .gc_blobs_with_grace(min_age_ms)
                .await
                .map_err(|e| e.to_string())?;
            if json_mode {
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
            } else {
                println!(
                    "scanned={} retained={} skipped_recent={} deleted={}",
                    report.scanned_blobs,
                    report.retained_blobs,
                    report.skipped_recent_blobs,
                    report.deleted_blobs.len()
                );
            }
            Ok(())
        }
        other => Err(format!("unknown subcommand `{other}`")),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match run_cmd(&args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forkstep_engine::ForkOptions;

    #[tokio::test]
    async fn inspect_ascii_and_json_on_forked_run() {
        let store = SqliteStore::in_memory().unwrap();
        let runner = Runner::new(store, RunnerConfig::default());

        runner
            .run("cli-root", |ctx| async move {
                let _: String = ctx.step("fetch", || async { Ok("docs".into()) }).await?;
                ctx.record_metric("tokens_in", 420.0).await;
                let _: String = ctx.step("summarize", || async { Ok("v1".into()) }).await?;
                Ok(())
            })
            .await
            .unwrap();

        runner
            .fork("cli-root", ForkOptions::from_name("summarize", "cli-fork"))
            .await
            .unwrap();

        runner
            .run("cli-fork", |ctx| async move {
                let _: String = ctx.step("fetch", || async { Ok("unused".into()) }).await?;
                let _: String = ctx.step("summarize", || async { Ok("v2".into()) }).await?;
                Ok(())
            })
            .await
            .unwrap();

        let root_trace = runner.inspect("cli-root").await.unwrap();
        let root_ascii = render_ascii_trace(&root_trace);
        assert!(root_ascii.contains("tokens_in=420"));

        let trace = runner.inspect("cli-fork").await.unwrap();
        let ascii = render_ascii_trace(&trace);
        assert!(ascii.contains("cli-root"));
        assert!(ascii.contains("cli-fork"));
        assert!(ascii.contains("fetch#0"));
        assert!(ascii.contains("summarize#0"));

        let json = serde_json::to_string(&trace).unwrap();
        assert!(json.contains("\"cli-fork\""));
    }
}
