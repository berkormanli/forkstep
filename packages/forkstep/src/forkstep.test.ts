import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  ForkstepError,
  type R2BucketLike,
  type WorkflowContext,
  createRunner,
  createWasmMemoryRunner,
} from "./index.js";

function createMockR2Bucket(): R2BucketLike {
  const objects = new Map<string, { bytes: Uint8Array; etag: string; uploaded: Date }>();
  let ver = 1;
  return {
    async get(key: string) {
      const entry = objects.get(key);
      if (!entry) return null;
      return {
        etag: entry.etag,
        async arrayBuffer() {
          return entry.bytes.buffer.slice(
            entry.bytes.byteOffset,
            entry.bytes.byteOffset + entry.bytes.byteLength
          ) as ArrayBuffer;
        },
      };
    },
    async put(key: string, value: ArrayBuffer | Uint8Array | string, options) {
      const existing = objects.get(key);
      if (options?.onlyIf?.etagDoesNotMatch === "*" && existing) {
        return null;
      }
      if (options?.onlyIf?.etagMatches && existing?.etag !== options.onlyIf.etagMatches) {
        return null;
      }
      const bytes =
        value instanceof Uint8Array
          ? new Uint8Array(value)
          : typeof value === "string"
            ? new TextEncoder().encode(value)
            : new Uint8Array(value);
      const etag = `etag-${ver++}`;
      objects.set(key, { bytes, etag, uploaded: new Date() });
      return { etag };
    },
    async delete(key: string) {
      objects.delete(key);
    },
    async list(options) {
      const prefix = options?.prefix ?? "";
      const out: Array<{ key: string; uploaded?: Date }> = [];
      for (const [k, entry] of objects.entries()) {
        if (k.startsWith(prefix)) out.push({ key: k, uploaded: entry.uploaded });
      }
      return { objects: out };
    },
  };
}

function makeTempDb(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  return path.join(dir, "runs.db");
}

test("1. native SQLite: crash recovery, reopen persistence, fork + overrides, inspect", async () => {
  const dbPath = makeTempDb("forkstep-ts-sqlite-");
  const runner = await createRunner({
    store: dbPath,
    defaultRetry: { maxAttempts: 1, initialMs: 1, backoff: 1, jitter: false },
  });

  let fetchCalls = 0;
  let crashed = false;
  const workflow = (model: string) => async (ctx: WorkflowContext) => {
    const docs = await ctx.step("fetch-docs", async () => {
      fetchCalls += 1;
      return "SQLite R2 VFS docs";
    });
    await ctx.recordMetric("tokens_in", 840);
    return ctx.step("summarize", async () => {
      if (!crashed) {
        crashed = true;
        throw new Error("simulated LLM timeout");
      }
      return `${model}:${docs}`;
    });
  };

  await assert.rejects(
    () => runner.run("research-42", workflow("gemini-v1")),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_STEP_EXHAUSTED"
  );
  assert.equal(fetchCalls, 1);

  // Reopen a brand new runner handle against the same SQLite file
  const reopened = await createRunner({ store: dbPath });
  const v1 = await reopened.run("research-42", workflow("gemini-v1"));
  assert.equal(v1, "gemini-v1:SQLite R2 VFS docs");
  assert.equal(fetchCalls, 1);

  const handle = await reopened.fork("research-42", {
    fromStep: "summarize",
    newRunId: "research-42-v2",
  });
  assert.equal(handle.new_run_id, "research-42-v2");
  const v2 = await reopened.run("research-42-v2", workflow("gemini-v2"));
  assert.equal(v2, "gemini-v2:SQLite R2 VFS docs");
  assert.equal(fetchCalls, 1);

  await reopened.fork("research-42", {
    fromStep: "fetch-docs",
    newRunId: "research-42-ov",
    overrides: { "fetch-docs#0": "OVERRIDDEN" },
  });
  const ov = await reopened.run("research-42-ov", workflow("gemini-v3"));
  assert.equal(ov, "gemini-v3:OVERRIDDEN");
  assert.equal(fetchCalls, 1);

  const trace = await reopened.inspect("research-42-v2");
  assert.equal(trace.status, "completed");
  assert.equal(trace.ancestry.length, 2);
  assert.ok(trace.steps.some((s) => s.metrics.tokens_in === 840));
});

test("2. native memory://: fork by sequence number & multi-level DAG", async () => {
  const runner = await createRunner({ store: "memory://" });
  let s1Runs = 0;

  const wf = (tag: string) => async (ctx: WorkflowContext) => {
    const a = await ctx.step("s1", () => {
      s1Runs += 1;
      return "root-s1";
    });
    const b = await ctx.step("s2", () => `${tag}-s2`);
    const c = await ctx.step("s3", () => `${a}|${b}`);
    return c;
  };

  assert.equal(await runner.run("r0", wf("v0")), "root-s1|v0-s2");
  await runner.fork("r0", { fromStep: 2, newRunId: "r1" });
  assert.equal(await runner.run("r1", wf("v1")), "root-s1|v1-s2");
  await runner.fork("r1", { fromStep: "s3", newRunId: "r2" });
  assert.equal(await runner.run("r2", wf("v2")), "root-s1|v1-s2");
  assert.equal(s1Runs, 1);

  const trace = await runner.inspect("r2");
  assert.deepEqual(
    trace.ancestry.map((a) => a.run_id),
    ["r0", "r1", "r2"]
  );
});

test("3. blob offloading (>16 KiB) on both Native SQLite and WASM R2Bucket", async () => {
  const big = "X".repeat(32_768);

  const nativeRunner = await createRunner({ store: makeTempDb("forkstep-ts-blob-") });
  const outNative = await nativeRunner.run("blob-native", (ctx) =>
    ctx.step("huge", () => big)
  );
  assert.equal(outNative, big);
  const nt = await nativeRunner.inspect("blob-native");
  assert.equal(nt.steps.find((s) => s.step_key === "huge#0")?.payload_kind, "blob_ref");
  const replayedNative = await nativeRunner.run("blob-native", (ctx) =>
    ctx.step("huge", () => {
      throw new Error("should replay");
    })
  );
  assert.equal(replayedNative, big);

  const bucket = createMockR2Bucket();
  const wasmRunner = await createRunner({ store: bucket, prefix: "blobs-test" });
  const outWasm = await wasmRunner.run("blob-wasm", (ctx) =>
    ctx.step("huge", () => big)
  );
  assert.equal(outWasm, big);
  const wt = await wasmRunner.inspect("blob-wasm");
  assert.equal(wt.steps.find((s) => s.step_key === "huge#0")?.payload_kind, "blob_ref");
});

test("4. retries: transient recovery, ERR_STEP_EXHAUSTED, and non-retryable hook", async () => {
  const runner = await createRunner({
    store: "memory://",
    defaultRetry: { maxAttempts: 3, initialMs: 1, backoff: 1, jitter: false },
  });

  let tries = 0;
  const recovered = await runner.run("retry-ok", (ctx) =>
    ctx.step("flaky", () => {
      tries += 1;
      if (tries < 3) throw new Error("503 transient");
      return "ok";
    })
  );
  assert.equal(recovered, "ok");
  assert.equal(tries, 3);

  let nrTries = 0;
  await assert.rejects(
    () =>
      runner.run("retry-stop", (ctx) =>
        ctx.step(
          "bad-arg",
          () => {
            nrTries += 1;
            throw new Error("400 invalid");
          },
          { retryable: () => false }
        )
      ),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_STEP_EXHAUSTED"
  );
  assert.equal(nrTries, 1);
});

test("5. strict (ERR_NONDETERMINISM) vs lenient replay mode", async () => {
  const dbPath = makeTempDb("forkstep-ts-det-");
  const strict = await createRunner({ store: dbPath, replayMode: "strict" });
  await strict.run("det-1", async (ctx) => {
    await ctx.step("alpha", () => 1);
    await ctx.step("beta", () => 2);
  });

  await assert.rejects(
    () => strict.run("det-1", (ctx) => ctx.step("gamma", () => 99)),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_NONDETERMINISM"
  );

  const lenient = await createRunner({ store: dbPath, replayMode: "lenient" });
  const out = await lenient.run("det-1", (ctx) => ctx.step("gamma", () => 99));
  assert.equal(out, 99);
});

test("6. sleep, waitForSignal, resume, and deterministic now() / uuid()", async () => {
  const bucket = createMockR2Bucket();
  const runner = await createRunner({ store: bucket, prefix: "agent-runs" });

  let planCalls = 0;
  const wf = async (ctx: WorkflowContext) => {
    const plan = await ctx.step("plan", () => {
      planCalls += 1;
      return "draft-plan";
    });
    const t0 = await ctx.now();
    const id = await ctx.uuid();
    await ctx.sleep("zero-wait", 0);
    const approved = await ctx.waitForSignal<{ ok: boolean }>("approval");
    return { plan, t0, id, approved };
  };

  await assert.rejects(
    () => runner.run("worker-1", wf),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_RUN_SUSPENDED"
  );
  assert.equal(planCalls, 1);

  await runner.signal("worker-1", "approval", { ok: true });
  const res = await runner.resume("worker-1", wf);
  assert.equal(res.plan, "draft-plan");
  assert.deepEqual(res.approved, { ok: true });
  assert.equal(planCalls, 1);
  assert.equal(res.id.length, 36);

  // Non-zero sleep suspends
  await assert.rejects(
    () => runner.run("sleep-1", (ctx) => ctx.sleep("pause", 60_000)),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_RUN_SUSPENDED"
  );
});

test("7. competing worker lease fencing (ERR_LEASE_HELD)", async () => {
  const dbPath = makeTempDb("forkstep-ts-lease-");
  const rA = await createRunner({ store: dbPath, workerId: "worker-a", leaseTtlMs: 30_000 });
  const rB = await createRunner({ store: dbPath, workerId: "worker-b", leaseTtlMs: 30_000 });

  await rA.run("shared", async (ctx) => {
    await ctx.step("hold", async () => {
      await assert.rejects(
        () => rB.run("shared", (ctxB) => ctxB.step("steal", () => "nope")),
        (err: unknown) => err instanceof ForkstepError && err.code === "ERR_LEASE_HELD"
      );
      return "held";
    });
  });
});

test("8. createWasmMemoryRunner & WASM R2Bucket fork with overrides", async () => {
  const mem = await createWasmMemoryRunner();
  const v1 = await mem.run("wm-1", async (ctx) => {
    const base = await ctx.step("base", () => "orig");
    return ctx.step("finish", () => `done:${base}`);
  });
  assert.equal(v1, "done:orig");

  await mem.fork("wm-1", {
    fromStep: "base",
    newRunId: "wm-2",
    overrides: { "base#0": "wasm-override" },
  });
  const v2 = await mem.run("wm-2", async (ctx) => {
    const base = await ctx.step("base", () => "never");
    return ctx.step("finish", () => `done:${base}`);
  });
  assert.equal(v2, "done:wasm-override");

  const bucket = createMockR2Bucket();
  const r2 = await createRunner({ store: bucket, prefix: "fork-r2" });
  await r2.run("r2-a", async (ctx) => {
    const x = await ctx.step("x", () => 10);
    return ctx.step("y", () => x + 1);
  });
  await r2.fork("r2-a", {
    fromStep: "x",
    newRunId: "r2-b",
    overrides: { "x#0": 99 },
  });
  const out = await r2.run("r2-b", async (ctx) => {
    const x = await ctx.step<number>("x", () => 0);
    return ctx.step("y", () => x + 1);
  });
  assert.equal(out, 100);
});

test("9. listRuns, listDueRuns, cancel, delete, gcBlobs, parallel, version & privacy", async () => {
  const keyHex = "cc".repeat(32);
  const runner = await createRunner({
    store: "memory://",
    encryptionKeyHex: keyHex,
    encryptionKeyId: "k1",
    redactFields: ["api_key"],
  });

  // Version + parallel + privacy redaction/encryption
  let aRuns = 0;
  let bRuns = 0;
  let failB = true;
  const runPar = () =>
    runner.run("par-ts", async (ctx) => {
      const v = await ctx.version("v-change", 0, 1);
      const res = await ctx.parallel<{ answer: string; api_key: string }>("fanout", {
        a: () => {
          aRuns += 1;
          return { answer: `v${v}-a`, api_key: "secret-a" };
        },
        b: () => {
          bRuns += 1;
          if (failB) {
            failB = false;
            throw new Error("b-once");
          }
          return { answer: `v${v}-b`, api_key: "secret-b" };
        },
      });
      return res;
    });

  await assert.rejects(() => runPar());
  const parOut = await runPar();
  assert.equal(parOut.a.answer, "v1-a");
  assert.equal(parOut.b.answer, "v1-b");
  assert.equal(parOut.a.api_key, "[REDACTED]");
  assert.equal(parOut.b.api_key, "[REDACTED]"); // Live execution matches replay!
  assert.equal(aRuns, 1); // Branch 'a' replayed with zero re-execution!
  assert.equal(bRuns, 2);

  // Replay reads decrypted & redacted api_key identically
  const replayed = await runPar();
  assert.deepEqual(replayed, parOut);

  // listRuns, cancel, delete, gcBlobs
  const bigRun = "Z".repeat(24_000);
  await runner.run("blob-to-delete", (ctx) => ctx.step("big", () => bigRun));
  assert.deepEqual((await runner.listRuns()).sort(), ["blob-to-delete", "par-ts"]);

  await assert.rejects(
    () => runner.run("wait-cancel", (ctx) => ctx.waitForSignal("go", 60_000)),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_RUN_SUSPENDED"
  );
  await runner.cancel("wait-cancel", "user requested");
  await assert.rejects(
    () => runner.run("wait-cancel", (ctx) => ctx.waitForSignal("go", 60_000)),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_RUN_CANCELLED"
  );

  // Due runs includes signaled run immediately
  await assert.rejects(
    () => runner.run("due-sig", (ctx) => ctx.waitForSignal("go")),
    (err: unknown) => err instanceof ForkstepError && err.code === "ERR_RUN_SUSPENDED"
  );
  await runner.signal("due-sig", "go", "wake!");
  const due = await runner.listDueRuns(10);
  assert.ok(due.includes("due-sig"));

  await runner.delete("blob-to-delete");
  const gcGrace = await runner.gcBlobs();
  assert.equal(gcGrace.deleted_blobs.length, 0);
  assert.equal(gcGrace.skipped_recent_blobs, 1);

  const gc = await runner.gcBlobs({ minAgeMs: 0 });
  assert.equal(gc.deleted_blobs.length, 1);
  assert.equal(gc.skipped_recent_blobs, 0);
});

test("10. @forkstep/native routes postgres:// URIs to PostgresStore", async () => {
  await assert.rejects(
    () => createRunner({ store: "postgres://127.0.0.1:1/nonexistent" }),
    (err: unknown) =>
      err instanceof ForkstepError &&
      err.code === "ERR_STORAGE" &&
      err.message.toLowerCase().includes("postgres")
  );
});
