# Forkstep System Architecture

---

## 1. Component Architecture

```mermaid
flowchart TB
    subgraph SDKs["Language SDKs"]
        TS["TypeScript (Node/Bun/Deno)"]
        CFW["Cloudflare Workers (WASM)"]
        PY["Python (PyO3 + asyncio)"]
        GO["Go (CGO)"]
        RS["Rust Crate"]
    end

    subgraph Core["Rust Workspace"]
        ENG["forkstep-engine\nReplay State Machine, DAG Fork Resolver,\nRetry Policy, Determinism Checker"]
        CORE["forkstep-core\nWire Codecs (.evt, .blob), BLAKE3, CBOR"]
        STOR["forkstep-store\nTapeStore trait (SQLite, S3/R2, Memory)"]
        FFI["forkstep-ffi\nC-ABI exports"]
    end

    TS & CFW & PY & GO & RS --> ENG --> CORE --> STOR
```

---

## 2. Deterministic Replay State Machine

When `runner.run(runId, workflowFn)` executes:

1. **Resolve Ancestry DAG:** If `runId` has a `parent`, walk `parent` pointers recursively (`root -> ... -> parent -> runId`) and assemble the effective historical event list up to each `fork_seq`.
2. **Acquire Lease:** Claim `runs/<runId>/head.json` via CAS (`If-Match`) with a TTL (e.g., 30s) and background heartbeat renewal.
3. **Replay Cursor (`cursor = 0`):**
   * Each time user code invokes `ctx.step(name, fn)`:
     * Compute canonical `step_key = "<name>#<occurrence_index>"`.
     * **Replay Hit (`cursor < history.len()`):**
       * Verify `history[cursor].step_key == step_key`. If mismatched (code changed non-deterministically), raise `ERR_NONDETERMINISM` (unless `replayMode: "lenient"` is enabled).
       * Return deserialized recorded output immediately—**`fn()` is never invoked**.
     * **Live Execution (`cursor >= history.len()`):**
       * Execute `fn()` with configured retry policy (exponential backoff + jitter).
       * Serialize output (offloading to `blobs/` if > 16 KiB), append `step_completed` event to `TapeStore`, advance `latest_seq`, and return the value.

```mermaid
flowchart LR
    CALL["ctx.step(name, fn)"] --> CHK{"Exists in\nReplay Tape?"}
    CHK -- "Yes (Replay)" --> VER{"step_key\nMatches?"}
    VER -- "Yes" --> RET1["Return Recorded Output\n(0 API Calls, <1ms)"]
    VER -- "No" --> ERR["ERR_NONDETERMINISM"]
    CHK -- "No (Live)" --> EXEC["Execute fn()\nwith Retry Policy"]
    EXEC --> SAVE["Persist .evt (+ .blob)\n& Advance Sequence"]
    SAVE --> RET2["Return Fresh Output"]
```

---

## 3. Time-Travel Forking & Debugging

* `runner.fork(sourceRunId, { fromStep, newRunId })` creates a new `head.json` pointing to `{ parent: { run_id: sourceRunId, fork_seq: stepSeq - 1 } }` in **O(1) time and zero data duplication**.
* Developers (or CI evals) can fork a single production agent trace into 10 parallel branches at the `"plan"` step to compare 10 different prompts/models against the exact same upstream tool outputs.
* **Override Injection:** `fork` also accepts `overrides: { "fetch-docs#0": mockedValue }` to test hypothetical "what-if" scenarios without modifying production code.

---

## 4. Cloudflare Workers & Serverless Suspension

On short-lived runtimes (Cloudflare Workers, AWS Lambda):
* `ctx.sleep(duration)` or `ctx.waitForSignal(signalName)` records a `sleep_scheduled` / `signal_waiting` event and cleanly throws an internal `SuspendExecution` control signal, releasing the Worker isolate immediately with zero idle billing.
* When a Cloudflare Cron, Queue message, or webhook fires later, calling `runner.resume(runId)` replays up to the suspension point in milliseconds and continues seamlessly.
