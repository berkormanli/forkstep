<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding-pack/lockup/svg/forkstep-lockup-color-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="branding-pack/lockup/svg/forkstep-lockup-color.svg" />
    <img alt="forkstep" src="branding-pack/lockup/svg/forkstep-lockup-color.svg" width="320" />
  </picture>
</p>

<p align="center">
  <strong>Zero-broker durable execution &amp; time-travel replay engine.</strong><br />
  Single Rust core backed by immutable <code>FSK1</code> tapes in SQLite or S3/R2 — replay crashes in milliseconds with $0 duplicate LLM/API calls.
</p>

---

## Why Forkstep

No Temporal cluster, no RabbitMQ, no external orchestrator required:
- **Deterministic Step Replay:** Every non-deterministic side effect (LLM call, HTTP request, tool execution, clock/UUID) is recorded into an immutable, content-addressed **execution tape** stored in local SQLite or S3/R2.
- **Instant Crash Recovery:** Crash on step 14? Restart on any machine—steps 1–13 replay from the tape in milliseconds with **\$0 duplicate LLM/API calls**.
- **Time-Travel Forking:** Branch any historical run from step N (`fork(runId, { fromStep, newRunId, overrides })`) in **O(1)** time with zero data duplication to test new prompts, swap models, or debug production failures deterministically.
- **Serverless Suspension:** `ctx.sleep()` and `ctx.waitForSignal()` emit `ERR_RUN_SUSPENDED` and release Cloudflare Worker isolates cleanly with zero idle billing.

---

## Quick Taste

```typescript
import { createRunner } from "forkstep";

const runner = await createRunner({
  store: "s3://my-bucket/agent-runs", // or "./local-runs.db" or R2Bucket
});

const result = await runner.run("research-agent-42", async (ctx) => {
  const docs = await ctx.step("fetch-docs", () => searchWeb("SQLite R2 VFS"));

  // Expensive LLM call is recorded once; never re-billed on crash/retry!
  const summary = await ctx.step("summarize", () =>
    llm.complete({ model: "gemini-pro", prompt: docs })
  );

  await ctx.step("publish", () => postReport(summary));
  return summary;
});

// Time-travel fork: branch from step "summarize" with a different model/prompt
const alt = await runner.fork("research-agent-42", {
  fromStep: "summarize",
  newRunId: "research-agent-42-v2",
});
```

---

## Documentation Index

| Document | Purpose |
| :--- | :--- |
| [Wire Format v1](docs/wire-format-v1.md) | Content-addressed execution tape format (`FSK1` `.evt` / `.blob`), step event records, fork ancestry DAG, and S3/R2 + SQLite storage layout. |
| [Architecture](docs/architecture.md) | Crate boundaries, deterministic replay state machine, fork/branch copy-on-write semantics, idempotency keys, and Workers support. |
| [API Reference](docs/api-reference.md) | Unified cross-language API (`createRunner`, `ctx.step`, `ctx.sleep`, `fork`, `inspect`, errors) for TS, Rust, Python, and Go. |
| [Implementation Roadmap](docs/implementation-roadmap.md) | Phased engineering milestones (M0–M3), deliverables, and acceptance criteria. |
| [Development Guide](docs/development-guide.md) | Toolchain setup (`cargo`, `pnpm`, `napi-rs`, `wasm-pack`, `maturin`, `go`), testing, and determinism guidelines. |

---

## Target Runtimes

| Runtime | Package | Storage Backends |
| :--- | :--- | :--- |
| **Rust** | `forkstep` | Local SQLite, S3/R2 (`object_store`), Memory |
| **Node / Bun / Deno** | `forkstep` (`@forkstep/native`) | Local SQLite, S3/R2 |
| **Cloudflare Workers** | `forkstep` (`@forkstep/wasm`) | Native `R2Bucket` / Durable Object SQLite |
| **Python** | `forkstep` | PyO3 / Maturin wheels + `ctypes` FFI (sync + `asyncio`) |
| **Go** | `github.com/forkstep/forkstep-go` | CGO (`forkstep-ffi`) |

---

## Repository Layout

```text
forkstep/
├── crates/
│   ├── forkstep/          # Top-level unified Rust facade (`create_runner`, `RunnerConfig`)
│   ├── forkstep-core/     # WASM-portable codecs (FSK1 .evt, .blob, canonical CBOR, BLAKE3, CRC-32C)
│   ├── forkstep-store/    # TapeStore trait: MemoryStore, SqliteStore, S3Store (If-Match CAS)
│   ├── forkstep-engine/   # Replay state machine, DAG fork resolver, retries, suspension, inspect
│   ├── forkstep-ffi/      # C-ABI shared library + include/forkstep.h
│   └── forkstep-cli/      # `forkstep inspect` & `forkstep list` CLI
├── packages/
│   ├── native/            # @forkstep/native (NAPI-RS addon)
│   ├── wasm/              # @forkstep/wasm (wasm-bindgen + R2Bucket adapter)
│   └── forkstep/          # Unified TypeScript SDK
├── bindings/
│   ├── python/            # Python SDK (PyO3/Maturin + ctypes FFI)
│   └── go/                # Go CGO SDK
├── examples/
│   ├── ai-agent-forking/
│   └── cloudflare-worker-durable/
├── branding-pack/         # Production logo kit (outlined SVGs, PNGs, favicons, app icons, OG cards)
├── site/                  # Static landing page & docs site (Coolify-ready)
└── docs/                  # Architecture, wire format v1, API reference, roadmap, dev guide
```

---

## Brand Assets

Production vector marks, outlined horizontal lockups, favicon pack, app icons, social preview cards (`1280×640`), and colour/usage rules live in [`branding-pack/`](branding-pack/README.md).
- **Palette:** Chrono Teal (`#0F2B30` Petrol Ink · `#0D9488` Chrono Teal · `#ECFEFF` Ice Mist · `#2DD4BF` Electric Mint · `#0B2226` Deep Abyss)
- **Wordmark:** Outlined **Sora Bold** (SIL OFL) — zero live `<text>` in any final SVG.
- **GitHub Social Preview:** Upload `branding-pack/social/og-dark.png` (or `og-light.png`) under *Settings → General → Social preview*.
