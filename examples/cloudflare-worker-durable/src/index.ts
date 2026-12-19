import { ForkstepError, type R2BucketLike, createRunner } from "forkstep";

export interface Env {
  TAPE_BUCKET: R2BucketLike;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const runId = url.searchParams.get("runId") ?? "worker-run-1";
    const runner = await createRunner({ store: env.TAPE_BUCKET, prefix: "tapes" });

    if (url.pathname === "/signal" && request.method === "POST") {
      const payload = await request.json();
      await runner.signal(runId, "approval", payload);
      return Response.json({ ok: true, runId });
    }

    try {
      const result = await runner.resume(runId, async (ctx) => {
        const draft = await ctx.step("draft", async () => ({ text: "Quarterly report draft" }));
        const approval = await ctx.waitForSignal<{ approved: boolean }>("approval");
        return { draft, approval };
      });
      return Response.json({ status: "completed", result });
    } catch (err) {
      if (err instanceof ForkstepError && err.code === "ERR_RUN_SUSPENDED") {
        return Response.json({ status: "suspended", runId, reason: err.message }, { status: 202 });
      }
      throw err;
    }
  },
};
