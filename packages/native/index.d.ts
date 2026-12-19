export declare class NativeRunner {
  constructor(storeUri: string, configJson?: string | null);
  startSession(runId: string): Promise<NativeSession>;
  fork(sourceRunId: string, optsJson: string): Promise<string>;
  signal(runId: string, signalName: string, payloadB64: string): Promise<void>;
  inspect(runId: string): Promise<string>;
  listRuns(): Promise<string[]>;
}

export declare class NativeSession {
  beginStep(name: string): Promise<string>;
  completeStep(
    stepKey: string,
    seq: number,
    payloadB64: string,
    startedAtMs: number,
    attempt: number
  ): Promise<void>;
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
  recordMetric(key: string, value: number): Promise<void>;
  sleep(name: string, durationMs: number): Promise<void>;
  waitForSignal(name: string, timeoutMs?: number | null): Promise<string>;
  finishOk(): Promise<void>;
  finishErr(errorCode: string, message: string): Promise<void>;
}
