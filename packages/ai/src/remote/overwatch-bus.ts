// File UUID: 6229cd7a-fc6f-4537-9eb3-327c1ff693d6
/**
 * OpenClaw's connection to the Overwatch message broker.
 *
 * Frames are `[topic, message]`, where message is Overwatch's JSON envelope
 * (overwatch_broker.message.Message): `{id, topic, timestamp, version: 1, data, metadata}`.
 * Endpoints follow overwatch_broker.paths: OVERWATCH_PUB_ENDPOINT / OVERWATCH_SUB_ENDPOINT,
 * else the node's private ipc sockets under $OVERWATCH_HOME/run when they exist, else
 * tcp://127.0.0.1:5556 (publish) and :5555 (subscribe).
 */
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { ZmtpSocket } from "./zmtp.js";

export type OverwatchMessage<T = Record<string, unknown>> = {
  id: string;
  topic: string;
  timestamp: string;
  version: 1;
  data: T;
  metadata?: Record<string, unknown> | null;
};

/** Same rule as overwatch_broker.paths.state_root. */
export function overwatchStateRoot(env: NodeJS.ProcessEnv = process.env): string {
  if (env.OVERWATCH_HOME) {
    return env.OVERWATCH_HOME;
  }
  if (process.platform === "darwin") {
    return path.join(os.homedir(), "Library", "Application Support", "Overwatch");
  }
  return path.join(os.homedir(), ".local", "state", "overwatch");
}

export function overwatchEndpoints(env: NodeJS.ProcessEnv = process.env): {
  pub: string;
  sub: string;
} {
  const run = path.join(overwatchStateRoot(env), "run");
  const pub =
    env.OVERWATCH_PUB_ENDPOINT ??
    (existsSync(path.join(run, "pub.sock"))
      ? `ipc://${path.join(run, "pub.sock")}`
      : "tcp://127.0.0.1:5556");
  const sub =
    env.OVERWATCH_SUB_ENDPOINT ??
    (existsSync(path.join(run, "sub.sock"))
      ? `ipc://${path.join(run, "sub.sock")}`
      : "tcp://127.0.0.1:5555");
  return { pub, sub };
}

type Handler = (message: OverwatchMessage) => void;

/** What the inference client and executor need from a bus (lets tests use an in-memory one). */
export type InferenceBus = {
  publish(topic: string, data: Record<string, unknown>, metadata?: Record<string, unknown>): void;
  on(prefix: string, handler: Handler): () => void;
  ready(prefix: string, timeoutMs?: number): Promise<void>;
  /** Keeps the process alive until the returned release runs (optional). */
  hold?(): () => void;
  close(): void;
};

/** A publisher and a subscriber on the broker, with prefix-routed handlers. */
export class OverwatchBus implements InferenceBus {
  private readonly pub: ZmtpSocket;
  private readonly sub: ZmtpSocket;
  private readonly handlers = new Map<string, Set<Handler>>();
  private started?: Promise<void>;
  private holders = 0;

  /**
   * keepAlive=false: the sockets don't hold the event loop open between calls, so a
   * CLI exits when its work is done; hold() pins them during a call.
   */
  constructor(
    readonly endpoints = overwatchEndpoints(),
    readonly source = "openclaw",
    private readonly keepAlive = true,
  ) {
    this.pub = new ZmtpSocket("PUB", endpoints.pub);
    this.sub = new ZmtpSocket("SUB", endpoints.sub);
    this.pub.setKeepAlive(keepAlive);
    this.sub.setKeepAlive(keepAlive);
    this.sub.on("message", (frames: Buffer[]) => this.dispatch(frames));
    // Transport errors reconnect inside ZmtpSocket; keep them off the process error path.
    this.pub.on("transport_error", () => {});
    this.sub.on("transport_error", () => {});
  }

  start(): Promise<void> {
    this.started ??= Promise.all([this.pub.connect(), this.sub.connect()]).then(() => undefined);
    return this.started;
  }

  publish(topic: string, data: Record<string, unknown>, metadata?: Record<string, unknown>): void {
    void this.start(); // sends queue until the handshake finishes
    const message: OverwatchMessage = {
      id: randomUUID(),
      topic,
      timestamp: new Date().toISOString(),
      version: 1,
      data,
      metadata: { source: this.source, ...metadata },
    };
    this.pub.send([topic, JSON.stringify(message)]);
  }

  /** Subscribes to a topic prefix. Returns an unsubscribe for the handler. */
  on(prefix: string, handler: Handler): () => void {
    void this.start();
    let set = this.handlers.get(prefix);
    if (!set) {
      set = new Set();
      this.handlers.set(prefix, set);
      this.sub.subscribe(prefix);
    }
    set.add(handler);
    return () => set.delete(handler);
  }

  /**
   * Waits until a subscription is live end to end (PUB/SUB "slow joiner"): publishes
   * `<prefix>__ping.<n>` until it comes back through the broker.
   */
  async ready(prefix: string, timeoutMs = 5_000): Promise<void> {
    await this.start();
    const token = `${prefix}__ping.${randomUUID()}`;
    await new Promise<void>((resolve, reject) => {
      const off = this.on(prefix, (message) => {
        if (message.topic === token) {
          cleanup();
          resolve();
        }
      });
      const tick = setInterval(() => this.publish(token, {}), 50);
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`Overwatch broker did not echo ${prefix} within ${timeoutMs}ms`));
      }, timeoutMs);
      const cleanup = () => {
        off();
        clearInterval(tick);
        clearTimeout(timer);
      };
      this.publish(token, {});
    });
  }

  private dispatch(frames: Buffer[]): void {
    const topic = frames[0]?.toString() ?? "";
    let message: OverwatchMessage;
    try {
      message = JSON.parse(frames[1]?.toString() ?? "null") as OverwatchMessage;
    } catch {
      return;
    }
    if (!message || typeof message !== "object") {
      return;
    }
    for (const [prefix, set] of this.handlers) {
      if (topic.startsWith(prefix)) {
        for (const handler of set) {
          handler(message);
        }
      }
    }
  }

  hold(): () => void {
    if (this.keepAlive) {
      return () => {};
    }
    if (this.holders++ === 0) {
      this.pub.setKeepAlive(true);
      this.sub.setKeepAlive(true);
    }
    let released = false;
    return () => {
      if (released) {
        return;
      }
      released = true;
      if (--this.holders === 0) {
        this.pub.setKeepAlive(false);
        this.sub.setKeepAlive(false);
      }
    };
  }

  close(): void {
    this.pub.close();
    this.sub.close();
  }
}
