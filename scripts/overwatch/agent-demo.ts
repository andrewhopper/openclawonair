// File UUID: d4a7f1e2-8c35-4b9a-a6e0-19f2c5b8e731
/**
 * Runs one turn of OpenClaw's real agent loop (@openclaw/agent-core Agent) with inference
 * moved out of the process: the runtime's provider registry is empty and holds no key, and
 * every model call goes over the Overwatch broker to an inference executor.
 *
 *   OPENCLAW_INFERENCE=overwatch node --import ./scripts/tsx.mjs scripts/overwatch/agent-demo.ts "prompt"
 *
 * Env: OPENCLAW_DEMO_BASE_URL (the model endpoint the executor should call),
 * OPENCLAW_DEMO_MODEL (default mock-openclaw-model), plus the broker env of the executor.
 * Prints the agent's events, then one JSON summary line starting with RESULT.
 */
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { Agent } from "@openclaw/agent-core";
import type { AgentEvent, AgentTool } from "@openclaw/agent-core/types";
import { createApiRegistry, createLlmRuntime, type Model } from "@openclaw/ai";
import {
  installOverwatchInference,
  remoteInferenceRequested,
  uninstallOverwatchInference,
} from "@openclaw/ai/remote";
import { Type } from "typebox";

const run = promisify(execFile);
const prompt = process.argv[2] ?? "Say hello from the node.";

if (!remoteInferenceRequested()) {
  console.error("Set OPENCLAW_INFERENCE=overwatch: this demo has no local model provider.");
  process.exit(2);
}
const client = installOverwatchInference({ workerWaitMs: 8_000 });

// No providers registered, no API key in this process: inference can only happen remotely.
const registry = createApiRegistry();
const runtime = createLlmRuntime(registry);

const model: Model<"openai-completions"> = {
  api: "openai-completions",
  provider: "mock",
  id: process.env.OPENCLAW_DEMO_MODEL ?? "mock-openclaw-model",
  name: "Scripted demo model",
  baseUrl: process.env.OPENCLAW_DEMO_BASE_URL ?? "http://127.0.0.1:8650/v1",
  reasoning: false,
  input: ["text"],
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 128_000,
  maxTokens: 1024,
};

const terminal: AgentTool = {
  name: "terminal",
  label: "terminal",
  description: "Run a shell command on this node and return its output.",
  parameters: Type.Object({ command: Type.String() }, { additionalProperties: false }),
  execute: async (_id, params) => {
    const { command } = params as { command: string };
    const { stdout, stderr } = await run("/bin/sh", ["-c", command], { timeout: 10_000 });
    return {
      content: [{ type: "text", text: JSON.stringify({ output: (stdout + stderr).trim() }) }],
      details: { command },
    };
  },
};

const agent = new Agent({
  runtime,
  sessionId: `demo-${process.pid}`,
  initialState: {
    model,
    systemPrompt: "You are OpenClaw running on Overwatch.",
    tools: [terminal],
  },
});

const seen: string[] = [];
const tools: string[] = [];
agent.subscribe((event: AgentEvent) => {
  seen.push(event.type);
  if (event.type === "tool_execution_start") {
    tools.push(event.toolName);
    console.log(`  tool     ${event.toolName} ${JSON.stringify(event.args)}`);
  }
});

const started = Date.now();
await agent.prompt(prompt);
await agent.waitForIdle();

const last = agent.state.messages.filter((m) => m.role === "assistant").at(-1);
const text =
  last && "content" in last && Array.isArray(last.content)
    ? last.content
        .filter((c): c is { type: "text"; text: string } => c.type === "text")
        .map((c) => c.text)
        .join("")
        .trim()
    : "";
const workers = client.workers().map((w) => w.worker_id);
const summary = {
  client_id: client.clientId,
  workers,
  tools,
  stop_reason: last && "stopReason" in last ? last.stopReason : undefined,
  error: last && "errorMessage" in last ? last.errorMessage : undefined,
  error_code: last && "errorCode" in last ? last.errorCode : undefined,
  text,
  local_providers: registry.getApiProviders().length,
  ms: Date.now() - started,
};
console.log(`RESULT ${JSON.stringify(summary)}`);
uninstallOverwatchInference();
process.exit(0);
