// File UUID: 146cf412-afbf-4134-93f4-3edbf04a4969
/**
 * The remote side of OpenClaw inference: a worker that owns the provider adapters and the
 * API keys, takes requests off the Overwatch broker, runs them with OpenClaw's own
 * @openclaw/ai providers, and streams the events back. It can run on any host that reaches
 * the broker. Before each request it asks the node's agentd for the e-stop, and refuses
 * the work while the e-stop is latched.
 */
import { randomUUID } from "node:crypto";
import os from "node:os";
import type { AssistantMessageEvent, StreamOptions } from "@openclaw/llm-core";
import type { ApiRegistry } from "../api-registry.js";
import { getEnvApiKey } from "../env-api-keys.js";
import { createLocalLlmRuntime } from "../stream.js";
import { readEstop, type EstopState } from "./agentd.js";
import {
  TOPIC_HELLO,
  errorAssistantMessage,
  toWireEvent,
  topicCancel,
  topicRequest,
  type InferenceEventEnvelope,
  type InferenceRequest,
  type WireEvent,
} from "./inference-protocol.js";
import { OverwatchBus, type InferenceBus } from "./overwatch-bus.js";

export type InferenceExecutorOptions = {
  registry: ApiRegistry;
  bus?: InferenceBus;
  workerId?: string;
  maxConcurrent?: number;
  helloIntervalMs?: number;
  /**
   * Base URLs this worker will send its keys to. A request whose model points anywhere
   * else is refused, so a client on the bus cannot redirect a key. Empty means any.
   */
  allowedBaseUrls?: string[];
  /** Key used when the provider has no key in the environment (e.g. a local model). */
  fallbackApiKey?: string;
  /** Check the Overwatch e-stop before each request (default true). */
  gate?: boolean;
  gateOnError?: "allow" | "block";
  readEstop?: () => Promise<EstopState>;
  log?: (line: string, fields?: Record<string, unknown>) => void;
};

export type InferenceExecutor = {
  workerId: string;
  bus: InferenceBus;
  ready: Promise<void>;
  stats(): { inflight: number; served: number; refused: number };
  close(): void;
};

export function startInferenceExecutor(options: InferenceExecutorOptions): InferenceExecutor {
  const workerId =
    options.workerId ?? `executor-${os.hostname().split(".")[0]}-${randomUUID().slice(0, 6)}`;
  const bus: InferenceBus = options.bus ?? new OverwatchBus(undefined, "openclaw-executor");
  const runtime = createLocalLlmRuntime(options.registry); // never routes back to the bus
  const max = options.maxConcurrent ?? 4;
  const allowed = (options.allowedBaseUrls ?? []).map((u) => u.replace(/\/+$/, ""));
  const gate = options.gate ?? true;
  const estop = options.readEstop ?? (() => readEstop(options.gateOnError ?? "allow"));
  const log = options.log ?? (() => {});
  const running = new Map<string, AbortController>();
  let served = 0;
  let refused = 0;
  let lastEstop: EstopState = { latched: false };

  const hello = () =>
    bus.publish(TOPIC_HELLO, {
      worker_id: workerId,
      apis: options.registry.getApiProviders().map((p) => p.api),
      inflight: running.size,
      max,
      host: os.hostname(),
      estop: { latched: lastEstop.latched, estopId: lastEstop.estopId },
    });

  const send = (request: InferenceRequest, seq: number, event: WireEvent) => {
    const envelope: InferenceEventEnvelope = { request_id: request.request_id, seq, event };
    bus.publish(`${request.reply}.${seq}`, envelope as unknown as Record<string, unknown>, {
      worker_id: workerId,
      session_id: request.session_id,
    });
  };

  async function handle(request: InferenceRequest): Promise<void> {
    const { model } = request;
    send(request, 0, { type: "accepted", worker_id: workerId });
    const refuse = (text: string, code: string) => {
      refused += 1;
      log("refused", { request_id: request.request_id, code, text });
      send(request, 1, {
        type: "error",
        reason: "error",
        error: errorAssistantMessage(model, text, "error", code),
      });
    };
    if (gate) {
      lastEstop = await estop();
      if (lastEstop.latched) {
        return refuse(
          `Overwatch e-stop ${lastEstop.estopId ?? "?"} is latched on this node (${lastEstop.reason ?? "no reason given"}). Inference was blocked; no model was called.`,
          "overwatch_estop",
        );
      }
    }
    const baseUrl = String(model.baseUrl ?? "").replace(/\/+$/, "");
    if (allowed.length > 0 && !allowed.includes(baseUrl)) {
      return refuse(
        `This inference worker does not serve ${baseUrl || "that endpoint"}.`,
        "base_url_not_allowed",
      );
    }
    if (!options.registry.getApiProvider(model.api)) {
      return refuse(`This inference worker has no provider for api "${model.api}".`, "no_provider");
    }
    const controller = new AbortController();
    running.set(request.request_id, controller);
    const streamOptions = {
      ...request.options,
      signal: controller.signal,
      apiKey: getEnvApiKey(model.provider) ?? options.fallbackApiKey,
    } as StreamOptions & Record<string, unknown>;
    log("start", {
      request_id: request.request_id,
      api: model.api,
      model: model.id,
      client: request.client_id,
    });
    let seq = 1;
    let terminal = false;
    try {
      const stream =
        request.kind === "stream"
          ? runtime.stream(model, request.context, streamOptions)
          : runtime.streamSimple(model, request.context, streamOptions);
      for await (const event of stream as AsyncIterable<AssistantMessageEvent>) {
        send(request, seq++, toWireEvent(event));
        if (event.type === "done" || event.type === "error") {
          terminal = true;
          break;
        }
      }
      if (!terminal) {
        const message = await stream.result();
        send(request, seq++, { type: "done", reason: "stop", message } as AssistantMessageEvent);
      }
      served += 1;
      log("done", { request_id: request.request_id, events: seq - 1 });
    } catch (error) {
      send(request, seq++, {
        type: "error",
        reason: controller.signal.aborted ? "aborted" : "error",
        error: errorAssistantMessage(model, `Inference worker failed: ${String(error)}`),
      });
    } finally {
      running.delete(request.request_id);
    }
  }

  bus.on(topicRequest(workerId), (message) => {
    const request = message.data as unknown as InferenceRequest;
    if (!request?.request_id || !request.reply || !request.model) {
      return;
    }
    if (running.size >= max) {
      refused += 1;
      send(request, 0, { type: "accepted", worker_id: workerId });
      send(request, 1, {
        type: "error",
        reason: "error",
        error: errorAssistantMessage(
          request.model,
          "Inference worker is at capacity.",
          "error",
          "busy",
        ),
      });
      return;
    }
    void handle(request);
  });
  bus.on(topicCancel(workerId), (message) => {
    const requestId = (message.data as { request_id?: string }).request_id;
    if (requestId) {
      running.get(requestId)?.abort();
    }
  });

  const ready = bus.ready(topicRequest(workerId)).then(() => {
    hello();
  });
  const timer = setInterval(() => {
    void (gate ? estop() : Promise.resolve(lastEstop)).then((state) => {
      lastEstop = state;
      hello();
    });
  }, options.helloIntervalMs ?? 1_000);

  return {
    workerId,
    bus,
    ready,
    stats: () => ({ inflight: running.size, served, refused }),
    close: () => {
      clearInterval(timer);
      for (const controller of running.values()) {
        controller.abort();
      }
      bus.close();
    },
  };
}
