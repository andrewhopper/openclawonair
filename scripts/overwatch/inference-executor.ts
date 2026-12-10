// File UUID: 5b0e7c3d-2a91-4d6f-8f14-c7e93a6d0b52
/**
 * Runs an OpenClaw inference executor on the Overwatch broker.
 *
 *   node --import ./scripts/tsx.mjs scripts/overwatch/inference-executor.ts
 *
 * Env: OVERWATCH_HOME / OVERWATCH_PUB_ENDPOINT / OVERWATCH_SUB_ENDPOINT (broker),
 * OPENCLAW_EXECUTOR_ID, OPENCLAW_EXECUTOR_MAX (default 4),
 * OPENCLAW_EXECUTOR_ALLOWED_BASE_URLS (comma list; keys only go there),
 * OPENCLAW_EXECUTOR_API_KEY (fallback key, e.g. for a local model),
 * OVERWATCH_GATE=0 to skip the e-stop check, OVERWATCH_GATE_ON_ERROR=allow|block.
 * Provider keys come from this process's own environment (OPENAI_API_KEY and so on).
 */
import { createApiRegistry } from "@openclaw/ai";
import { registerBuiltInApiProviders } from "@openclaw/ai/providers";
import { overwatchEndpoints, startInferenceExecutor } from "@openclaw/ai/remote";

const env = process.env;
const registry = createApiRegistry();
registerBuiltInApiProviders(registry);

const executor = startInferenceExecutor({
  registry,
  workerId: env.OPENCLAW_EXECUTOR_ID,
  maxConcurrent: Number(env.OPENCLAW_EXECUTOR_MAX ?? 4),
  allowedBaseUrls: (env.OPENCLAW_EXECUTOR_ALLOWED_BASE_URLS ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean),
  fallbackApiKey: env.OPENCLAW_EXECUTOR_API_KEY,
  gate: env.OVERWATCH_GATE !== "0",
  gateOnError: env.OVERWATCH_GATE_ON_ERROR === "block" ? "block" : "allow",
  log: (event, fields) =>
    console.log(JSON.stringify({ at: new Date().toISOString(), event, ...fields })),
});

await executor.ready;
console.log(
  JSON.stringify({ event: "ready", worker_id: executor.workerId, endpoints: overwatchEndpoints() }),
);

const stop = () => {
  executor.close();
  process.exit(0);
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
