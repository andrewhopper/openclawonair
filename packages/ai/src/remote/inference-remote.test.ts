// File UUID: 7e2c9b41-0d5f-4a63-b8e2-5f1a3c7d9e60
import type {
  AssistantMessage,
  AssistantMessageEvent,
  Model,
  StreamOptions,
} from "@openclaw/llm-core";
import { createAssistantMessageEventStream } from "@openclaw/llm-core/event-stream";
import { afterEach, describe, expect, it } from "vitest";
import { createApiRegistry } from "../api-registry.js";
import { makeProviderModel } from "../providers/provider-model.test-support.js";
import {
  createLlmRuntime,
  getRemoteInferenceProvider,
  setRemoteInferenceProvider,
} from "../stream.js";
import {
  createOverwatchInferenceClient,
  type OverwatchInferenceClient,
} from "./inference-client.js";
import { startInferenceExecutor, type InferenceExecutor } from "./inference-executor.js";
import { errorAssistantMessage, toWireOptions } from "./inference-protocol.js";
import type { InferenceBus, OverwatchMessage } from "./overwatch-bus.js";

/** In-memory stand-in for the Overwatch broker: prefix routing, async delivery. */
class MemoryBus implements InferenceBus {
  static all = new Set<MemoryBus>();
  readonly published: OverwatchMessage[] = [];
  private readonly handlers = new Map<string, Set<(m: OverwatchMessage) => void>>();
  constructor() {
    MemoryBus.all.add(this);
  }
  publish(topic: string, data: Record<string, unknown>) {
    const message: OverwatchMessage = { id: "m", topic, timestamp: "", version: 1, data };
    this.published.push(message);
    queueMicrotask(() => {
      for (const bus of MemoryBus.all) {
        for (const [prefix, set] of bus.handlers) {
          if (topic.startsWith(prefix)) {
            for (const handler of set) handler(message);
          }
        }
      }
    });
  }
  on(prefix: string, handler: (m: OverwatchMessage) => void) {
    const set = this.handlers.get(prefix) ?? new Set();
    this.handlers.set(prefix, set);
    set.add(handler);
    return () => set.delete(handler);
  }
  async ready() {}
  close() {
    MemoryBus.all.delete(this);
  }
}

const model: Model = makeProviderModel("test-remote", "fixture", "remote-model", {
  baseUrl: "http://allowed.test/v1",
});

function fixtureRegistry(seen: StreamOptions[] = []) {
  const registry = createApiRegistry();
  const run = (m: Model, _c: unknown, options?: StreamOptions) => {
    seen.push(options ?? {});
    const stream = createAssistantMessageEventStream();
    const message: AssistantMessage = {
      ...errorAssistantMessage(m, ""),
      errorMessage: undefined,
      stopReason: "stop",
      content: [{ type: "text", text: "hi there" }],
    };
    queueMicrotask(() => {
      stream.push({ type: "start", partial: { ...message, content: [] } });
      stream.push({ type: "text_start", contentIndex: 0, partial: { ...message, content: [] } });
      stream.push({ type: "text_delta", contentIndex: 0, delta: "hi ", partial: message });
      stream.push({ type: "text_delta", contentIndex: 0, delta: "there", partial: message });
      stream.push({ type: "text_end", contentIndex: 0, content: "hi there", partial: message });
      stream.push({ type: "done", reason: "stop", message });
      stream.end();
    });
    return stream;
  };
  registry.registerApiProvider({ api: "test-remote", stream: run, streamSimple: run });
  return registry;
}

let client: OverwatchInferenceClient | undefined;
let executor: InferenceExecutor | undefined;
afterEach(() => {
  setRemoteInferenceProvider(undefined);
  client?.close();
  executor?.close();
  client = executor = undefined;
});

async function collect(events: AsyncIterable<AssistantMessageEvent>) {
  const out: AssistantMessageEvent[] = [];
  for await (const event of events) out.push(event);
  return out;
}

function setup(
  overrides: Partial<Parameters<typeof startInferenceExecutor>[0]> = {},
  seen?: StreamOptions[],
) {
  executor = startInferenceExecutor({
    registry: fixtureRegistry(seen),
    bus: new MemoryBus(),
    workerId: "w1",
    allowedBaseUrls: ["http://allowed.test/v1"],
    fallbackApiKey: "executor-key",
    readEstop: async () => ({ latched: false }),
    helloIntervalMs: 20,
    ...overrides,
  });
  client = createOverwatchInferenceClient({
    bus: new MemoryBus(),
    clientId: "c1",
    workerWaitMs: 500,
  });
  return { executor, client };
}

describe("remote inference over the Overwatch bus", () => {
  it("runs the model on the executor and replays its events in order", async () => {
    const seen: StreamOptions[] = [];
    const { client } = setup({}, seen);
    const stream = client.streamSimple(
      model,
      { messages: [] },
      { apiKey: "client-key", maxTokens: 9 },
    );
    const events = await collect(stream);
    expect(events.map((e) => e.type)).toEqual([
      "start",
      "text_start",
      "text_delta",
      "text_delta",
      "text_end",
      "done",
    ]);
    const final = await stream.result();
    expect(final.content).toEqual([{ type: "text", text: "hi there" }]);
    // the client's key never crosses the bus; the executor uses its own
    expect(seen[0]?.apiKey).toBe("executor-key");
    expect(seen[0]?.maxTokens).toBe(9);
  });

  it("routes every runtime through the installed remote provider", async () => {
    setup();
    setRemoteInferenceProvider(client);
    expect(getRemoteInferenceProvider()).toBe(client);
    const runtime = createLlmRuntime(createApiRegistry()); // no local providers at all
    const message = await runtime.completeSimple(model, { messages: [] });
    expect(message.stopReason).toBe("stop");
  });

  it("refuses while the Overwatch e-stop is latched, without calling the model", async () => {
    const seen: StreamOptions[] = [];
    const { client } = setup(
      { readEstop: async () => ({ latched: true, estopId: "est_1", reason: "brake" }) },
      seen,
    );
    const message = await client.streamSimple(model, { messages: [] }).result();
    expect(message.stopReason).toBe("error");
    expect(message.errorCode).toBe("overwatch_estop");
    expect(seen).toHaveLength(0);
  });

  it("will not send its key to a base URL it does not serve", async () => {
    const { client } = setup();
    const other = { ...model, baseUrl: "https://attacker.test/v1" };
    const message = await client.streamSimple(other, { messages: [] }).result();
    expect(message.errorCode).toBe("base_url_not_allowed");
  });

  it("fails the turn when no worker is on the bus", async () => {
    client = createOverwatchInferenceClient({
      bus: new MemoryBus(),
      clientId: "c2",
      workerWaitMs: 100,
    });
    const message = await client.streamSimple(model, { messages: [] }).result();
    expect(message.errorCode).toBe("no_inference_worker");
  });

  it("strips credentials, signals and callbacks from wire options", () => {
    const wire = toWireOptions({
      apiKey: "k",
      headers: { authorization: "x" },
      signal: new AbortController().signal,
      onPayload: () => undefined,
      temperature: 0.2,
    } as StreamOptions);
    expect(wire).toEqual({ temperature: 0.2 });
  });
});
