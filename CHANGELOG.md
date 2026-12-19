# Changelog

All notable changes to **Forkstep** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-19 (Beta)

### Added
- **Wake index & resilient poller:** Added `put_wake_entry`, `delete_wake_entry`, and `list_due_runs` across `TapeStore` (`MemoryStore`, `SqliteStore`, `S3Store`, `PostgresStore`, and WASM R2), plus `WakePoller` with `PollReport`, per-run error isolation, configurable retry backoff (`with_retry_backoff_ms`, default 5s), and explicit `on_tick` error reporting in `run_loop`.
- **Run lifecycle, retention & safe blob GC:** Added `cancel`, `delete(run_id, force)`, `prune_runs(RetentionPolicy)`, and `gc_blobs()` / `gc_blobs_with_grace(min_age_ms)` (default 10-minute grace period, pre-scan blob timestamp snapshot, `skipped_recent_blobs`, and abort on undecodable events) across the engine, FFI, CLI (`due`, `cancel`, `delete`, `gc --min-age-ms`), native/WASM bindings, TypeScript, Python, and Go SDKs.
- **Parallel steps:** Added order-independent parallel execution groups (`ctx.parallel` / `Parallel`) across Rust, FFI, TypeScript, Python, and Go SDKs with partial crash recovery on resume.
- **Workflow versioning:** Added `ctx.version(change_id, min_supported, max_supported)` returning `0` on legacy unversioned tapes when `min_supported == 0` so workflow code can evolve safely under strict replay.
- **PostgreSQL store across runtimes:** Added `PostgresStore` (`postgres://` / `postgresql://`, `tokio-postgres`) with automatic schema creation (`_fs_runs`, `_fs_events`, `_fs_blobs`, `_fs_wake_index`), transactional `etag_version` CAS fencing, wake index, and timestamped blob GC across Rust, `@forkstep/native` (`NativeRunner.connect` / `createRunner`), `forkstep-ffi`, `forkstep-cli`, Python, and Go.
- **Payload privacy (encryption & consistent redaction):** Added WASM-portable `XChaCha20-Poly1305` `FSE1` payload encryption with `KeyRing` rotation (keyed BLAKE3 24-byte deterministic nonce including plaintext hash + `run_id:step_key` AAD) and recursive CBOR/JSON field redaction (`RedactionPolicy`) returning the effective redacted payload identically on both live execution and replay.
- **TS SDK `listRuns`:** Exposed `runner.listRuns()` (and `runner.listDueRuns()`, `cancel()`, `delete()`, `gcBlobs()`).
- **Bun runtime support:** Added `pnpm --filter forkstep test:bun` and CI verification on both Node 22 and Bun.
- **Decoder fuzzing:** Added 6 `proptest` fuzz suites in `crates/forkstep-core/tests/fuzz_decoders.rs` and `cargo-fuzz` targets under `fuzz/`.
- **MinIO & Postgres CI tests:** Added `crates/forkstep-store/tests/s3_minio_tests.rs` and `crates/forkstep-store/tests/postgres_tests.rs`.
- **CI & release workflows:** Added `.github/workflows/ci.yml` (with runner-side MinIO health polling instead of container `curl`) and tag-triggered `.github/workflows/release.yml` (using supported `macos-15` and `macos-15-intel` runners).
- **License & documentation:** Added root `LICENSE` (MIT), install instructions, Beta stability statement, and known limits in `README.md`.

### Fixed
- **Version alignment:** Aligned Cargo workspace, Python (`pyproject.toml` / `Cargo.toml`), and npm package versions to `0.2.0` (Beta).
- **Blob GC data-loss hazards:** Prevented deleting in-flight uploads (`put_blob` before `append_event`) via default grace period + pre-scan snapshot, and aborted GC on corrupt/undecodable events instead of treating their blobs as unreferenced.
- **`WakePoller` head-of-line blocking:** Prevented a single failing run from halting `poll_once` or starving newer due runs, and surfaced errors in `run_loop`.
- **Redaction replay mismatch:** `complete_step` now returns the effective post-redaction payload so live and replayed runs observe identical values.
- **`wait_for_signal` timeout enforcement:** Previously ignored `_timeout_ms` in `forkstep-engine/src/session.rs`. Now persists the wake deadline into `RunHead.wake_at_ms` and the wake index, returning `ERR_SIGNAL_TIMEOUT` when `now >= deadline`.
- **Unknown FSK1 flag bits:** `decode_event` now rejects reserved/unknown event flag bits with `ERR_CORRUPT_TAPE`.
- **Go module path:** Updated `bindings/go/go.mod` from `github.com/forkstep/forkstep-go` to `github.com/berkormanli/forkstep/bindings/go` so `go get` resolves cleanly.

## [0.1.0] - 2026-12-19

### Added
- Initial release of Forkstep (`forkstep-core`, `forkstep-store`, `forkstep-engine`, `forkstep-ffi`, `forkstep-cli`, `@forkstep/native`, `@forkstep/wasm`, `forkstep`, Python bindings, Go bindings, and examples).
- Deterministic CBOR event tape, BLAKE3 content-addressed zstd blob offloading, CAS lease fencing, time-travel `fork()` with step overrides, replay modes (`strict` / `lenient`), `MemoryStore`, `SqliteStore`, `S3Store`, and Cloudflare R2 WASM adapter.
- Production `branding-pack/` (Chrono Teal) and static documentation site (`site/`).
