// File UUID: ca15552b-dbf8-46cd-a78c-cd6c931a4cbc
/**
 * The OpenClaw side of remote inference: a provider that runs no model and holds no key.
 * Every streamSimple/stream call is published to a live inference worker on the Overwatch
 * broker, and the worker's AssistantMessageEvents are replayed into the local stream.
 */
import { randomUUID } from "node:crypto";
import os from "node:os";
import type {
  Api,
  AssistantMessageEvent,
  AssistantMessageEventStreamContract,
  Context,
  Model,
  StreamOptions,
} from "@openclaw/llm-core";
import { createAssistantMessageEventStream } from "@openclaw/llm-core/event-stream";
import type { RegisteredApiProvider } from "../api-registry.js";
import {
  TOPIC_HELLO,
  errorAssistantMessage,
  toWireOptions,
  topicCancel,
  topicReply,
  topicRequest,
  type InferenceEventEnvelope,
  type InferenceRequest,
  type StreamKind,
  type WorkerHello,
} from "./inference-protocol.js";
import { OverwatchBus, type InferenceBus } from "./overwatch-bus.js";

export type OverwatchInferenceClientOptions = {
  bus?: InferenceBus;
  clientId?: string;
  /** How long to wait for a live worker before failing the turn. */
  workerWaitMs?: number;
  /** A worker is live if it said hello within this window. */
  workerTtlMs?: number;
  /** Fail the turn when no event arrives for this long. */
  idleTimeoutMs?: number;
  /** Pin requests to one worker id. */
  workerId?: string;
  /**
   * Keep the broker sockets holding the event loop open between calls (default false,
   * so a CLI exits when its turn ends; each call pins the sockets while it runs).
   */
  keepAlive?: boolean;
};

type LiveWorker = WorkerHello & { seenAt: number };

export type OverwatchInferenceClient = RegisteredApiProvider & {
  readonly clientId: string;
  readonly bus: InferenceBus;
  /** Workers heard from recently. */
  workers(): LiveWorker[];
  close(): void;
};

export function createOverwatchInferenceClient(
  options: OverwatchInferenceClientOptions = {},
): OverwatchInferenceClient {
  const clientId =
    options.clientId ??
    `openclaw-${os.hostname().split(".")[0]}-${process.pid}-${randomUUID().slice(0, 8)}`;
  const bus: InferenceBus =
    options.bus ?? new OverwatchBus(undefined, "openclaw", options.keepAlive ?? false);
  const workerWaitMs = options.workerWaitMs ?? 10_000;
  const workerTtlMs = options.workerTtlMs ?? 3_000;
  const idleTimeoutMs = options.idleTimeoutMs ?? 120_000;
  const workers = new Map<string, LiveWorker>();
  const inflight = new Map<string, (envelope: InferenceEventEnvelope) => void>();
  const replyTopic = topicReply(clientId);

  bus.on(TOPIC_HELLO, (message) => {
    const hello = message.data as unknown as WorkerHello;
    if (typeof hello?.worker_id === "string") {
      workers.set(hello.worker_id, { ...hello, seenAt: Date.now() });
    }
  });
  bus.on(`${replyTopic}.`, (message) => {
    const envelope = message.data as unknown as InferenceEventEnvelope;
    inflight.get(envelope?.request_id)?.(envelope);
  });
  // Subscriptions must be live before the first request, or the first replies are lost.
  const ready = bus.ready(`${replyTopic}.`).then(() => bus.ready(TOPIC_HELLO));
  ready.catch(() => {}); // surfaced per request as an error event, not as an unhandled rejection

  const live = (api: Api) =>
    [...workers.values()].filter(
      (w) =>
        Date.now() - w.seenAt < workerTtlMs &&
        (options.workerId === undefined || w.worker_id === options.workerId) &&
        (w.apis === "*" || w.apis.includes(api)) &&
        w.inflight < w.max,
    );

  async function pickWorker(api: Api, signal?: AbortSignal): Promise<LiveWorker | undefined> {
    const deadline = Date.now() + workerWaitMs;
    while (Date.now() < deadline && !signal?.aborted) {
      const candidates = live(api).sort((a, b) => a.inflight / a.max - b.inflight / b.max);
      if (candidates[0]) {
        return candidates[0];
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    return undefined;
  }

  function start(
    kind: StreamKind,
    model: Model<Api>,
    context: Context,
    streamOptions?: StreamOptions,
  ): AssistantMessageEventStreamContract {
    const stream = createAssistantMessageEventStream();
    const requestId = randomUUID();
    const signal = streamOptions?.signal;
    let finished = false;
    let idle: NodeJS.Timeout | undefined;
    let worker: LiveWorker | undefined;
    // Keep the process alive while this call waits on the broker.
    const release = bus.hold?.() ?? (() => {});

    const finish = (terminal?: AssistantMessageEvent) => {
      if (finished) {
        return;
      }
      finished = true;
      release();
      clearTimeout(idle);
      inflight.delete(requestId);
      signal?.removeEventListener("abort", onAbort);
      if (terminal) {
        stream.push(terminal);
      }
      stream.end();
    };
    const fail = (text: string, reason: "error" | "aborted" = "error", code?: string) =>
      finish({ type: "error", reason, error: errorAssistantMessage(model, text, reason, code) });
    const armIdle = () => {
      clearTimeout(idle);
      idle = setTimeout(
        () => fail(`No inference events from the Overwatch bus for ${idleTimeoutMs}ms`),
        idleTimeoutMs,
      );
      idle.unref?.();
    };
    const onAbort = () => {
      if (worker) {
        bus.publish(topicCancel(worker.worker_id), { request_id: requestId });
      }
      fail("Request aborted", "aborted", "aborted");
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    // In-order replay: the broker keeps one publisher's order, the seq makes it explicit.
    let nextSeq = 1;
    const held = new Map<number, InferenceEventEnvelope>();
    inflight.set(requestId, (envelope) => {
      if (finished) {
        return;
      }
      armIdle();
      if (envelope.event.type === "accepted") {
        return;
      }
      held.set(envelope.seq, envelope);
      for (let next = held.get(nextSeq); next; next = held.get(nextSeq)) {
        held.delete(nextSeq);
        nextSeq += 1;
        const event = next.event as AssistantMessageEvent;
        if (event.type === "done" || event.type === "error") {
          finish(event);
          return;
        }
        stream.push(event);
      }
    });

    void (async () => {
      try {
        await ready;
        if (signal?.aborted) {
          return onAbort();
        }
        worker = await pickWorker(model.api, signal);
        if (finished) {
          return;
        }
        if (!worker) {
          return fail(
            `No inference worker for api "${model.api}" answered on the Overwatch bus within ${workerWaitMs}ms`,
            "error",
            "no_inference_worker",
          );
        }
        const request: InferenceRequest = {
          request_id: requestId,
          client_id: clientId,
          session_id: streamOptions?.sessionId,
          kind,
          model: JSON.parse(JSON.stringify(model)) as Model<Api>,
          context: JSON.parse(JSON.stringify(context)) as Context,
          options: toWireOptions(streamOptions),
          reply: replyTopic,
        };
        armIdle();
        bus.publish(topicRequest(worker.worker_id), request as unknown as Record<string, unknown>, {
          session_id: streamOptions?.sessionId,
        });
      } catch (error) {
        fail(`Overwatch inference failed before the request was sent: ${String(error)}`);
      }
    })();

    return stream;
  }

  return {
    api: "*" as Api,
    clientId,
    bus,
    stream: (model, context, options) => start("stream", model, context, options),
    streamSimple: (model, context, options) => start("streamSimple", model, context, options),
    workers: () => [...workers.values()].filter((w) => Date.now() - w.seenAt < workerTtlMs),
    close: () => bus.close(),
  };
}
