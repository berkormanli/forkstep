export declare class NativeRunner {
  constructor(storeUri: string, configJson?: string | null);
  static connect(storeUri: string, configJson?: string | null): Promise<NativeRunner>;
  startSession(runId: string): Promise<NativeSession>;
  fork(sourceRunId: string, optsJson: string): Promise<string>;
  signal(runId: string, signalName: string, payloadB64: string): Promise<void>;
  inspect(runId: string): Promise<string>;
  listRuns(): Promise<string[]>;
  listDueRuns(limit?: number | null): Promise<string[]>;
  cancel(runId: string, reason?: string | null): Promise<void>;
  deleteRun(runId: string, force?: boolean | null): Promise<void>;
  gcBlobs(minAgeMs?: number | null): Promise<string>;
}

export declare class NativeSession {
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
  recordMetric(key: string, value: number): Promise<void>;
  sleep(name: string, durationMs: number): Promise<void>;
  waitForSignal(name: string, timeoutMs?: number | null): Promise<string>;
  version(changeId: string, minSupported: number, maxSupported: number): Promise<number>;
  beginParallelGroup(groupName: string): Promise<string>;
  beginParallelBranch(groupKey: string, branchName: string): Promise<string>;
  finishParallelGroup(groupKey: string): Promise<void>;
  finishOk(): Promise<void>;
  finishErr(errorCode: string, message: string): Promise<void>;
}
