export type ReplayMode = "strict" | "lenient";

export interface RetryPolicy {
  maxAttempts: number;
  initialMs: number;
  backoff: number;
  jitter?: boolean;
}

export interface R2ObjectLike {
  etag?: string;
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface R2BucketLike {
  get(key: string): Promise<R2ObjectLike | null>;
  put(
    key: string,
    value: ArrayBuffer | Uint8Array | string,
    options?: { onlyIf?: { etagMatches?: string; etagDoesNotMatch?: string } }
  ): Promise<{ etag?: string } | null>;
  delete?(key: string): Promise<void>;
  list(options?: { prefix?: string }): Promise<{ objects: Array<{ key: string; uploaded?: Date }> }>;
}

export interface RunnerConfig {
  store: string | R2BucketLike;
  prefix?: string;
  inlineThresholdBytes?: number;
  leaseTtlMs?: number;
  defaultRetry?: RetryPolicy;
  replayMode?: ReplayMode;
  workerId?: string;
  encryptionKeyHex?: string;
  encryptionKeyId?: string;
  redactFields?: string[];
}

export interface GcReport {
  scanned_blobs: number;
  retained_blobs: number;
  skipped_recent_blobs: number;
  deleted_blobs: string[];
}

export interface ForkOptions {
  fromStep: string | number;
  newRunId: string;
  overrides?: Record<string, unknown>;
}

export interface ForkHandle {
  source_run_id: string;
  new_run_id: string;
  fork_seq: number;
  from_step: string;
}

export interface AncestryLink {
  run_id: string;
  fork_seq: number | null;
  event_count: number;
}

export interface TraceStep {
  source_run_id: string;
  seq: number;
  step_key: string;
  kind: string;
  attempt: number;
  started_at_ms: number;
  finished_at_ms: number;
  duration_ms: number;
  payload_kind: string | null;
  payload_bytes: number | null;
  error_code: string | null;
  error_message: string | null;
  signal_name: string | null;
  wake_at_ms: number | null;
  metrics: Record<string, number>;
}

export interface RunTrace {
  run_id: string;
  status: "running" | "suspended" | "completed" | "failed";
  latest_seq: number;
  ancestry: AncestryLink[];
  steps: TraceStep[];
  total_duration_ms: number;
  created_at_ms: number;
  updated_at_ms: number;
}

export type ForkstepErrorCode =
  | "ERR_NONDETERMINISM"
  | "ERR_LEASE_HELD"
  | "ERR_STEP_EXHAUSTED"
  | "ERR_RUN_SUSPENDED"
  | "ERR_SIGNAL_TIMEOUT"
  | "ERR_RUN_CANCELLED"
  | "ERR_CORRUPT_TAPE"
  | "ERR_NOT_FOUND"
  | "ERR_STORAGE"
  | "ERR_INVALID_ARGUMENT";

export class ForkstepError extends Error {
  public readonly code: ForkstepErrorCode;

  constructor(code: ForkstepErrorCode, message: string) {
    super(message);
    this.name = "ForkstepError";
    this.code = code;
  }
}

export function parseBackendError(err: unknown): ForkstepError {
  if (err instanceof ForkstepError) return err;
  const raw = typeof err === "string" ? err : err instanceof Error ? err.message : String(err);
  const sep = raw.indexOf("::");
  if (sep > 0) {
    const code = raw.slice(0, sep) as ForkstepErrorCode;
    const message = raw.slice(sep + 2);
    return new ForkstepError(code, message);
  }
  return new ForkstepError("ERR_STORAGE", raw);
}

function stableSortValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(stableSortValue);
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) =>
      a < b ? -1 : a > b ? 1 : 0
    );
    const out: Record<string, unknown> = {};
    for (const [k, v] of entries) {
      out[k] = stableSortValue(v);
    }
    return out;
  }
  return value;
}

export function encodePayloadB64(value: unknown): string {
  const json = JSON.stringify(stableSortValue(value === undefined ? null : value));
  return Buffer.from(json, "utf8").toString("base64");
}

export function decodePayloadB64<T>(b64: string): T {
  const json = Buffer.from(b64, "base64").toString("utf8");
  return JSON.parse(json) as T;
}

export function isR2Bucket(store: string | R2BucketLike): store is R2BucketLike {
  return (
    typeof store === "object" &&
    store !== null &&
    typeof store.get === "function" &&
    typeof store.put === "function" &&
    typeof store.list === "function"
  );
}

export function serializeConfig(config: RunnerConfig): string {
  const out: Record<string, unknown> = {};
  if (config.inlineThresholdBytes !== undefined) {
    out.inline_threshold_bytes = config.inlineThresholdBytes;
  }
  if (config.leaseTtlMs !== undefined) out.lease_ttl_ms = config.leaseTtlMs;
  if (config.replayMode !== undefined) out.replay_mode = config.replayMode;
  if (config.workerId !== undefined) out.worker_id = config.workerId;
  if (config.encryptionKeyHex !== undefined) out.encryption_key_hex = config.encryptionKeyHex;
  if (config.encryptionKeyId !== undefined) out.encryption_key_id = config.encryptionKeyId;
  if (config.redactFields !== undefined) out.redact_fields = config.redactFields;
  if (config.defaultRetry !== undefined) {
    out.default_retry = {
      max_attempts: config.defaultRetry.maxAttempts,
      initial_ms: config.defaultRetry.initialMs,
      backoff: config.defaultRetry.backoff,
      jitter: config.defaultRetry.jitter ?? true,
    };
  }
  return JSON.stringify(out);
}
