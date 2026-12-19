# Forkstep API Reference (Unified Cross-Language Contract)

---

## 1. Configuration (`RunnerConfig`)

| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `store` | `string \| R2Bucket` | *(required)* | Local SQLite path (`./runs.db`), S3/R2 URI (`s3://bucket/prefix`), or Cloudflare `R2Bucket`. |
| `inlineThresholdBytes` | `number` | `16384` (16 KiB) | Payloads larger than this are offloaded to content-addressed `blobs/`. |
| `leaseTtlMs` | `number` | `30000` | Lease duration for exclusive run ownership. |
| `defaultRetry` | `RetryPolicy` | `{ maxAttempts: 3, initialMs: 500, backoff: 2.0 }` | Default retry policy for failed steps. |
| `replayMode` | `"strict" \| "lenient"` | `"strict"` | `"strict"` raises `ERR_NONDETERMINISM` if step keys diverge on replay. |

---

## 2. Runner & Context API

### `runner.run(runId, fn, opts?) -> T`
Starts or resumes `runId`, replaying completed steps and executing remaining ones.

### `runner.fork(sourceRunId, opts) -> ForkHandle`
Creates a zero-copy branched run starting before `fromStep` (by step name or sequence number).
```typescript
interface ForkOptions {
  fromStep: string | number;
  newRunId: string;
  overrides?: Record<string, unknown>;
}
```

### `runner.signal(runId, signalName, payload) -> void`
Delivers an external event (e.g., human approval or webhook) to a waiting run.

### `runner.inspect(runId) -> RunTrace`
Returns the full DAG ancestry, step timeline, durations, custom metrics (e.g., LLM token counts), and status for UI visualizers or CLI debugging.

### Workflow Context (`ctx`)
| Method | Signature | Description |
| :--- | :--- | :--- |
| `ctx.step` | `(name, fn, opts?) -> Promise<T>` | Executes & records a durable step (replayed automatically on resume). |
| `ctx.sleep` | `(name, durationMs) -> Promise<void>` | Durable timer; suspends cleanly on serverless runtimes. |
| `ctx.waitForSignal` | `(name, timeoutMs?) -> Promise<T>` | Pauses until `runner.signal(runId, name, payload)` is called. |
| `ctx.now` | `() -> number` | Deterministic recorded timestamp (safe for replay). |
| `ctx.uuid` | `() -> string` | Deterministic recorded UUIDv7 (safe for replay). |
| `ctx.recordMetric` | `(key, value) -> void` | Attaches custom telemetry (tokens, cost, latency) to the current step. |

---

## 3. Error Taxonomy

| Code | Meaning |
| :--- | :--- |
| `ERR_NONDETERMINISM` | Workflow code invoked a different `step_key` than recorded on the tape during replay. |
| `ERR_LEASE_HELD` | Another active worker currently holds a valid lease on `run_id`. |
| `ERR_STEP_EXHAUSTED` | Step failed after exhausting `maxAttempts`. |
| `ERR_RUN_SUSPENDED` | Internal/catchable signal indicating run paused on `sleep` or `waitForSignal`. |
| `ERR_CORRUPT_TAPE` | CRC-32C or BLAKE3 mismatch on `.evt` or `.blob`. |

---

## 4. Multi-Language Examples

### Python (Ideal for AI Agent Frameworks)
```python
from forkstep import create_runner

runner = create_runner(store="s3://my-bucket/agents")

async def agent(ctx):
    plan = await ctx.step("plan", lambda: call_llm("Make a plan"))
    code = await ctx.step("code", lambda: call_llm(f"Implement: {plan}"))
    return code

result = await runner.run("agent-101", agent)
```

### Rust
```rust
let runner = forkstep::create_runner(RunnerConfig::sqlite("./runs.db")).await?;
let out = runner.run("job-1", |ctx| async move {
    let data = ctx.step("fetch", || fetch_api()).await?;
    ctx.step("transform", || process(data)).await
}).await?;
```
