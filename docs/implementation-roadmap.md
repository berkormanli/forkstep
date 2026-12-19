# Forkstep Implementation Roadmap

---

## Milestone 0: Core Tape Codecs & Storage (`forkstep-core`, `forkstep-store`)
- [x] Scaffold Cargo workspace (`forkstep`, `forkstep-{core,store,engine,ffi,cli}`) and `pnpm` workspace.
- [x] Implement `.evt` and `.blob` CBOR + zstd + CRC-32C + BLAKE3 codecs (WASM-portable via `ruzstd` + RFC 8878 raw-block frame encoder).
- [x] Implement `TapeStore` trait for `MemoryStore`, `SqliteStore`, and `S3Store` (`object_store` with `If-Match` leasing).
- [x] **Acceptance Criteria:** Unit tests verify blob offloading (>16 KiB), lease fencing (`ERR_LEASE_HELD`), and corrupt tape detection.

## Milestone 1: Replay State Machine & Time-Travel Forking (`forkstep-engine`)
- [x] Implement `ctx.step`, `ctx.now`, `ctx.uuid`, exponential-backoff retries, background lease heartbeat renewal, and strict/lenient determinism checking.
- [x] Implement DAG ancestry resolver and O(1) `runner.fork(fromStep, overrides)`.
- [x] Implement `ctx.sleep` and `ctx.waitForSignal` with clean serverless suspension/resume.
- [x] **Acceptance Criteria:** Simulated crash after step 5 resumes and completes steps 6–10 with zero re-execution of steps 1–5; branching a run at step 3 produces divergent outputs with shared zero-copy prefix; long-running step keeps lease fenced via heartbeat.

## Milestone 2: TypeScript SDK (Node / Bun / Deno) & Cloudflare Workers
- [x] Build `@forkstep/native` (NAPI-RS) and `@forkstep/wasm` (`wasm-bindgen` + R2 binding).
- [x] Ship unified `forkstep` TS SDK with full TypeScript generic inference on `ctx.step<T>()`.
- [x] Ship `examples/ai-agent-forking` and `examples/cloudflare-worker-durable`.

## Milestone 3: Python & Go SDKs + CLI Inspector
- [x] Build Python SDK (`PyO3` / Maturin `PyRunner`+`PySession` + `ctypes` FFI fallback) supporting both `async def` and synchronous functions.
- [x] Build Go SDK wrapping `forkstep-ffi`.
- [x] Build `forkstep inspect <run_id>` & `forkstep list` CLI to render ASCII/JSON execution trees, fork DAGs, and token/latency breakdowns.
