import { createRunner, type WorkflowContext } from "forkstep";

const storeArgIdx = process.argv.indexOf("--store");
const storePath =
  (storeArgIdx >= 0 && process.argv[storeArgIdx + 1]) ||
  process.env.FORKSTEP_STORE ||
  "./example-agent-runs.db";

const runner = await createRunner({ store: storePath });

async function researchAgent(model: string, ctx: WorkflowContext) {
  const docs = await ctx.step("fetch-docs", async () => {
    return ["SQLite R2 VFS notes", "Deterministic CBOR spec"];
  });

  await ctx.recordMetric("tokens_in", 1420);
  const summary = await ctx.step("summarize", async () => {
    return `[${model}] ${docs.join(" | ")}`;
  });

  return summary;
}

const v1 = await runner.run("research-agent-42", (ctx) => researchAgent("gemini-pro", ctx));
console.log("v1:", v1);

await runner.fork("research-agent-42", {
  fromStep: "summarize",
  newRunId: "research-agent-42-v2",
});

const v2 = await runner.run("research-agent-42-v2", (ctx) => researchAgent("gemini-flash", ctx));
console.log("v2 (forked):", v2);

const trace = await runner.inspect("research-agent-42-v2");
console.log("ancestry:", trace.ancestry);
