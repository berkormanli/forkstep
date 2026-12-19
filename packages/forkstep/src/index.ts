import {
  type ForkHandle,
  type ForkOptions,
  ForkstepError,
  type GcReport,
  type R2BucketLike,
  type RunTrace,
  type RunnerConfig,
  decodePayloadB64,
  encodePayloadB64,
  isR2Bucket,
  parseBackendError,
  serializeConfig,
} from "./types.js";

export * from "./types.js";

interface SessionBackend {
  beginStep(name: string): Promise<string>;
  completeStep(
    stepKey: string,
    seq: number,
    payloadB64: string,
    startedAtMs: number,
    attempt: number
  ): Promise<string>;
  failStep(
    stepKey: string,
    errorCode: string,
    message: string,
    retryable: boolean,
    attempt: number,
    startedAtMs: number
  ): Promise<string>;
  now(): Promise<number>;
  uuid(): Promise<string>;
  recordMetric(key: string, value: number): Promise<void> | void;
  sleep(name: string, durationMs: number): Promise<void>;
  waitForSignal(name: string, timeoutMs?: number | null): Promise<string>;
  version(changeId: string, minSupported: number, maxSupported: number): Promise<number>;
  beginParallelGroup(groupName: string): Promise<string> | string;
  beginParallelBranch(groupKey: string, branchName: string): Promise<string>;
  finishParallelGroup(groupKey: string): Promise<void> | void;
  finishOk(): Promise<void>;
  finishErr(errorCode: string, message: string): Promise<void>;
}

interface RunnerBackend {
  startSession(runId: string): Promise<SessionBackend>;
  fork(sourceRunId: string, optsJson: string): Promise<string>;
  signal(runId: string, signalName: string, payloadB64: string): Promise<void>;
  inspect(runId: string): Promise<string>;
  listRuns(): Promise<string[] | string>;
  listDueRuns(limit?: number | null): Promise<string[] | string>;
  cancel(runId: string, reason?: string | null): Promise<void>;
  deleteRun(runId: string, force?: boolean | null): Promise<void>;
  gcBlobs(minAgeMs?: number | null): Promise<string>;
}

export interface StepOptions {
  retryable?: (err: unknown) => boolean;
}

export class WorkflowContext {
  constructor(private readonly session: SessionBackend) {}

  async step<T>(
    name: string,
    fn: () => T | Promise<T>,
    opts?: StepOptions
  ): Promise<T> {
    let rawDecision: string;
    try {
      rawDecision = await this.session.beginStep(name);
    } catch (err) {
      throw parseBackendError(err);
    }

    const decision = JSON.parse(rawDecision) as
      | { action: "replay"; step_key: string; payload_b64: string }
      | { action: "execute"; step_key: string; seq: number; started_at_ms: number };

    if (decision.action === "replay") {
      return decodePayloadB64<T>(decision.payload_b64);
    }

    let attempt = 1;
    while (true) {
      const startedAtMs = decision.started_at_ms ?? Date.now();
      try {
        const value = await fn();
        const effectiveB64 = await this.session.completeStep(
          decision.step_key,
          decision.seq,
          encodePayloadB64(value),
          startedAtMs,
          attempt
        );
        return effectiveB64 ? decodePayloadB64<T>(effectiveB64) : value;
      } catch (err) {
        if (err instanceof ForkstepError) throw err;
        const retryable = opts?.retryable ? opts.retryable(err) : true;
        const msg = err instanceof Error ? err.message : String(err);
        const failJson = await this.session.failStep(
          decision.step_key,
          "ERR_STEP_FAILED",
          msg,
          retryable,
          attempt,
          startedAtMs
        );
        const failDecision = JSON.parse(failJson) as {
          exhausted: boolean;
          retry_delay_ms?: number;
          error_code?: string;
          error_message?: string;
        };
        if (failDecision.exhausted) {
          throw new ForkstepError(
            (failDecision.error_code ?? "ERR_STEP_EXHAUSTED") as ForkstepError["code"],
            failDecision.error_message ?? msg
          );
        }
        const delay = failDecision.retry_delay_ms ?? 1;
        await new Promise((resolve) => setTimeout(resolve, delay));
        attempt += 1;
      }
    }
  }

  async sleep(name: string, durationMs: number): Promise<void> {
    try {
      await this.session.sleep(name, durationMs);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async waitForSignal<T = unknown>(name: string, timeoutMs?: number): Promise<T> {
    try {
      const b64 = await this.session.waitForSignal(name, timeoutMs ?? null);
      return decodePayloadB64<T>(b64);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async now(): Promise<number> {
    try {
      return await this.session.now();
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async uuid(): Promise<string> {
    try {
      return await this.session.uuid();
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async recordMetric(key: string, value: number): Promise<void> {
    await this.session.recordMetric(key, value);
  }

  async version(changeId: string, minSupported: number, maxSupported: number): Promise<number> {
    try {
      return await this.session.version(changeId, minSupported, maxSupported);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async parallel<T>(
    groupName: string,
    tasks: Record<string, () => T | Promise<T>>
  ): Promise<Record<string, T>> {
    const groupKey = await this.session.beginParallelGroup(groupName);
    const entries = Object.entries(tasks);
    const results = await Promise.all(
      entries.map(async ([branchName, fn]) => {
        let rawDecision: string;
        try {
          rawDecision = await this.session.beginParallelBranch(groupKey, branchName);
        } catch (err) {
          throw parseBackendError(err);
        }
        const decision = JSON.parse(rawDecision) as
          | { action: "replay"; step_key: string; payload_b64: string }
          | { action: "execute"; step_key: string; seq: number; started_at_ms: number };
        if (decision.action === "replay") {
          return [branchName, decodePayloadB64<T>(decision.payload_b64)] as const;
        }
        const val = await fn();
        const effectiveB64 = await this.session.completeStep(
          decision.step_key,
          decision.seq,
          encodePayloadB64(val),
          decision.started_at_ms ?? Date.now(),
          1
        );
        return [branchName, effectiveB64 ? decodePayloadB64<T>(effectiveB64) : val] as const;
      })
    );
    await this.session.finishParallelGroup(groupKey);
    return Object.fromEntries(results);
  }
}

export class Runner {
  constructor(private readonly backend: RunnerBackend) {}

  async run<T>(
    runId: string,
    workflowFn: (ctx: WorkflowContext) => Promise<T> | T
  ): Promise<T> {
    let session: SessionBackend;
    try {
      session = await this.backend.startSession(runId);
    } catch (err) {
      throw parseBackendError(err);
    }
    const ctx = new WorkflowContext(session);
    try {
      const result = await workflowFn(ctx);
      await session.finishOk();
      return result;
    } catch (err) {
      const parsed = parseBackendError(err);
      if (parsed.code !== "ERR_RUN_SUSPENDED") {
        await session.finishErr(parsed.code, parsed.message).catch(() => {});
      }
      throw parsed;
    }
  }

  async resume<T>(
    runId: string,
    workflowFn: (ctx: WorkflowContext) => Promise<T> | T
  ): Promise<T> {
    return this.run(runId, workflowFn);
  }

  async fork(sourceRunId: string, opts: ForkOptions): Promise<ForkHandle> {
    const payload: Record<string, unknown> = {
      from_step: opts.fromStep,
      new_run_id: opts.newRunId,
    };
    if (opts.overrides) {
      const overridesB64: Record<string, string> = {};
      for (const [k, v] of Object.entries(opts.overrides)) {
        overridesB64[k] = encodePayloadB64(v);
      }
      payload.overrides_b64 = overridesB64;
    }
    try {
      const raw = await this.backend.fork(sourceRunId, JSON.stringify(payload));
      return JSON.parse(raw) as ForkHandle;
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async signal(runId: string, signalName: string, payload: unknown): Promise<void> {
    try {
      await this.backend.signal(runId, signalName, encodePayloadB64(payload));
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async inspect(runId: string): Promise<RunTrace> {
    try {
      const raw = await this.backend.inspect(runId);
      return JSON.parse(raw) as RunTrace;
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async listRuns(): Promise<string[]> {
    try {
      const raw = await this.backend.listRuns();
      return Array.isArray(raw) ? raw : (JSON.parse(raw) as string[]);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async listDueRuns(limit = 100): Promise<string[]> {
    try {
      const raw = await this.backend.listDueRuns(limit);
      return Array.isArray(raw) ? raw : (JSON.parse(raw) as string[]);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async cancel(runId: string, reason?: string): Promise<void> {
    try {
      await this.backend.cancel(runId, reason ?? null);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async delete(runId: string, opts?: { force?: boolean }): Promise<void> {
    try {
      await this.backend.deleteRun(runId, opts?.force ?? false);
    } catch (err) {
      throw parseBackendError(err);
    }
  }

  async gcBlobs(opts?: { minAgeMs?: number }): Promise<GcReport> {
    try {
      const raw = await this.backend.gcBlobs(opts?.minAgeMs ?? null);
      return JSON.parse(raw) as GcReport;
    } catch (err) {
      throw parseBackendError(err);
    }
  }
}

async function createNativeBackend(store: string, cfgJson: string): Promise<RunnerBackend> {
  const { createRequire } = await import("node:module");
  const req = createRequire(import.meta.url);
  const native = req("@forkstep/native") as {
    NativeRunner: {
      new (storeUri: string, configJson?: string | null): RunnerBackend;
      connect?: (storeUri: string, configJson?: string | null) => Promise<RunnerBackend>;
    };
  };
  if (typeof native.NativeRunner.connect === "function") {
    try {
      return await native.NativeRunner.connect(store, cfgJson);
    } catch (err) {
      throw parseBackendError(err);
    }
  }
  return new native.NativeRunner(store, cfgJson);
}

async function createWasmBackend(
  store: R2BucketLike | "memory://",
  prefix: string | undefined,
  cfgJson: string
): Promise<RunnerBackend> {
  const wasm = (await import("@forkstep/wasm")) as {
    WasmRunner: {
      createMemory(configJson?: string): RunnerBackend;
      createR2(bucket: unknown, prefix?: string, configJson?: string): RunnerBackend;
    };
  };
  if (store === "memory://") {
    return wasm.WasmRunner.createMemory(cfgJson);
  }
  return wasm.WasmRunner.createR2(store, prefix, cfgJson);
}

export async function createRunner(config: RunnerConfig): Promise<Runner> {
  const cfgJson = serializeConfig(config);
  if (isR2Bucket(config.store)) {
    return new Runner(await createWasmBackend(config.store, config.prefix, cfgJson));
  }
  return new Runner(await createNativeBackend(config.store, cfgJson));
}

export async function createWasmMemoryRunner(
  config: Omit<RunnerConfig, "store"> = {}
): Promise<Runner> {
  const cfgJson = serializeConfig({ ...config, store: "memory://" });
  return new Runner(await createWasmBackend("memory://", undefined, cfgJson));
}
