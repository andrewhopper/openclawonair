// File UUID: 9a5e4a05-af15-4130-b5f1-461b90a78f07
/**
 * Wire protocol for OpenClaw inference over the Overwatch broker.
 *
 *   inference.worker.hello            executor heartbeat  {worker_id, apis, inflight, max, host}
 *   inference.request.<worker_id>     client -> executor  {request_id, client_id, kind, model, context, options, reply}
 *   inference.cancel.<worker_id>      client -> executor  {request_id}
 *   <reply>.<seq>                     executor -> client  {request_id, seq, event}
 *       reply = inference.event.<client_id>; event is an AssistantMessageEvent, or
 *       {type: "accepted"} at seq 0. `text_delta` events travel without `partial`
 *       (the llm-core contract lets plain text deltas omit it).
 *
 * Credentials never travel: options are stripped of apiKey, headers, signal and callbacks,
 * and the executor attaches its own key.
 */
import type {
  Api,
  AssistantMessage,
  AssistantMessageEvent,
  Context,
  Model,
} from "@openclaw/llm-core";

export const TOPIC_HELLO = "inference.worker.hello";
export const topicRequest = (workerId: string) => `inference.request.${workerId}`;
export const topicCancel = (workerId: string) => `inference.cancel.${workerId}`;
export const topicReply = (clientId: string) => `inference.event.${clientId}`;

export type StreamKind = "stream" | "streamSimple";

export type WorkerHello = {
  worker_id: string;
  apis: string[] | "*";
  inflight: number;
  max: number;
  host: string;
  estop?: { latched: boolean; estopId?: string };
};

export type InferenceRequest = {
  request_id: string;
  client_id: string;
  session_id?: string;
  kind: StreamKind;
  model: Model<Api>;
  context: Context;
  options: Record<string, unknown>;
  reply: string;
};

export type WireEvent = { type: "accepted"; worker_id: string } | AssistantMessageEvent;

export type InferenceEventEnvelope = {
  request_id: string;
  seq: number;
  event: WireEvent;
};

const STRIPPED_OPTIONS = new Set([
  "apiKey",
  "headers",
  "signal",
  "onPayload",
  "onResponse",
  "transport",
]);

/** JSON-safe copy of stream options without credentials, signals or callbacks. */
export function toWireOptions(options: object | undefined): Record<string, unknown> {
  if (!options) {
    return {};
  }
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(options)) {
    if (STRIPPED_OPTIONS.has(key) || typeof value === "function" || value === undefined) {
      continue;
    }
    try {
      out[key] = JSON.parse(JSON.stringify(value)) as unknown;
    } catch {
      // not JSON-safe: stays on this side of the bus
    }
  }
  return out;
}

/** Drops the per-token snapshot from plain text deltas before they go on the bus. */
export function toWireEvent(event: AssistantMessageEvent): AssistantMessageEvent {
  if (event.type === "text_delta" && event.partial) {
    const { partial: _partial, ...rest } = event;
    return rest;
  }
  return event;
}

/** A terminal error message for failures that happen before or around the provider. */
export function errorAssistantMessage(
  model: Pick<Model<Api>, "api" | "provider" | "id">,
  message: string,
  reason: "error" | "aborted" = "error",
  errorCode?: string,
): AssistantMessage {
  return {
    role: "assistant",
    content: [],
    api: model.api,
    provider: model.provider,
    model: model.id,
    usage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
    },
    stopReason: reason,
    errorMessage: message,
    ...(errorCode ? { errorCode } : {}),
    timestamp: Date.now(),
  } as AssistantMessage;
}
