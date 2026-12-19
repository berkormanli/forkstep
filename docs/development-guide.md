# Forkstep Development Guide

---

## 1. Prerequisites
- **Rust 1.82+** + `wasm32-unknown-unknown` target + `wasm-pack`
- **Node 22+** + **`pnpm` 9+** (always use `pnpm`, never `npm`)
- **Python 3.10+** + `maturin` + `pytest`
- **Go 1.23+**

## 2. Build & Test Commands
```bash
# Rust workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# JS / TS (pnpm)
pnpm install
pnpm --filter @forkstep/native build
pnpm --filter @forkstep/wasm build
pnpm --filter forkstep test

# Python
cd bindings/python && maturin develop --release && pytest

# Go
cargo build --release -p forkstep-ffi && cd bindings/go && go test ./...
```

## 3. Determinism & Serialization Rules
1. **CBOR Canonical Encoding:** All step outputs use deterministic CBOR encoding so `input_hash` and replay comparisons are byte-identical across Rust, JS, Python, and Go.
2. **Crash-Injection Testing:** Every engine feature MUST include a crash-injection test that kills the runner mid-workflow (between step execution and tape commit, and after commit before next step) to verify idempotency and clean resume.
3. **WASM Portability:** `forkstep-core` and `forkstep-engine` must remain free of OS threads/filesystem APIs so Cloudflare Workers execute the exact same replay state machine.
