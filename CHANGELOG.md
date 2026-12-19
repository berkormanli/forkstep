# Changelog

All notable changes to **Forkstep** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-19

### Added
- **Wake index & poller:** Added `put_wake_entry`, `delete_wake_entry`, and `list_due_runs` across `TapeStore` (`MemoryStore`, `SqliteStore`, `S3Store`, `PostgresStore`, and WASM R2), plus `WakePoller` (`poll_once` and `run_loop`) to wake suspended runs without scanning all `runs/` keys.
- **Run lifecycle & retention/GC:** Added `cancel`, `delete(run_id, force)`, `prune_runs(RetentionPolicy)`, and `gc_blobs()` across the engine, FFI, CLI (`due`, `cancel`, `delete`, `gc`), native/WASM bindings, TypeScript, Python, and Go SDKs.
- **Parallel steps:** Added order-independent parallel execution groups (`ctx.parallel` / `Parallel`) across Rust, FFI, TypeScript, Python, and Go SDKs with partial crash recovery on resume.
- **Workflow versioning:** Added `ctx.version(change_id, min_supported, max_supported)` returning `0` on legacy unversioned tapes when `min_supported == 0` so workflow code can evolve safely under strict replay.
- **PostgreSQL store:** Added `PostgresStore` (`postgres` Cargo feature via `tokio-postgres`) with automatic schema creation (`_fs_runs`, `_fs_events`, `_fs_blobs`, `_fs_wake_index`), transactional `etag_version` CAS fencing, wake index, and blob GC.
- **Payload privacy (encryption & redaction):** Added WASM-portable `XChaCha20-Poly1305` `FSE1` payload encryption with `KeyRing` rotation (keyed BLAKE3 24-byte deterministic nonce + `run_id:step_key` AAD, backward-compatible passthrough for legacy unencrypted tapes) and recursive CBOR/JSON field redaction (`RedactionPolicy`).
- **TS SDK `listRuns`:** Exposed `runner.listRuns()` (and `runner.listDueRuns()`, `cancel()`, `delete()`, `gcBlobs()`).
- **Bun runtime support:** Added `pnpm --filter forkstep test:bun` and CI verification on both Node 22 and Bun.
- **Decoder fuzzing:** Added 6 `proptest` fuzz suites in `crates/forkstep-core/tests/fuzz_decoders.rs` and `cargo-fuzz` targets under `fuzz/`.
- **MinIO & Postgres CI tests:** Added `crates/forkstep-store/tests/s3_minio_tests.rs` (8-worker CAS race, wake index, GC; live MinIO when `FORKSTEP_S3_TEST_URI` is set) and `crates/forkstep-store/tests/postgres_tests.rs` (live Postgres when `FORKSTEP_POSTGRES_URL` is set).
- **CI & release workflows:** Added `.github/workflows/ci.yml` and tag-triggered `.github/workflows/release.yml` for per-platform `@forkstep/native` binaries, `@forkstep/wasm`, `forkstep`, `forkstep-cli`, and `libforkstep_ffi`.
- **License & documentation:** Added root `LICENSE` (MIT), install instructions, stability statement, and known limits in `README.md`.

### Fixed
- **`wait_for_signal` timeout enforcement:** Previously ignored `_timeout_ms` in `forkstep-engine/src/session.rs`. Now persists the wake deadline into `RunHead.wake_at_ms` and the wake index, returning `ERR_SIGNAL_TIMEOUT` when `now >= deadline`.
- **Go module path:** Updated `bindings/go/go.mod` from `github.com/forkstep/forkstep-go` to `github.com/berkormanli/forkstep/bindings/go` so `go get` resolves cleanly.

## [0.1.0] - 2026-12-19

### Added
- Initial release of Forkstep (`forkstep-core`, `forkstep-store`, `forkstep-engine`, `forkstep-ffi`, `forkstep-cli`, `@forkstep/native`, `@forkstep/wasm`, `forkstep`, Python bindings, Go bindings, and examples).
- Deterministic CBOR event tape, BLAKE3 content-addressed zstd blob offloading, CAS lease fencing, time-travel `fork()` with step overrides, replay modes (`strict` / `lenient`), `MemoryStore`, `SqliteStore`, `S3Store`, and Cloudflare R2 WASM adapter.
- Production `branding-pack/` (Chrono Teal) and static documentation site (`site/`).
