// File UUID: 78993fe1-109d-48da-b9f2-8333f38b0d82
/**
 * Minimal ZMTP 3.0 client (NULL mechanism, PUB and SUB only) over tcp:// or ipc://.
 *
 * The Overwatch broker is a libzmq XSUB/XPUB proxy. OpenClaw talks to it with this
 * dependency-free client instead of a native zeromq binding, so the inference seam adds
 * no install step to OpenClaw. We advertise ZMTP 3.0, so libzmq peers fall back to the
 * 3.0 subscription form (a message whose first byte is 0x01 subscribe, 0x00 cancel).
 *
 * Spec: https://rfc.zeromq.org/spec/23/ (ZMTP 3.0), https://rfc.zeromq.org/spec/24/ (NULL).
 */
import { EventEmitter } from "node:events";
import net from "node:net";

export type ZmtpSocketType = "PUB" | "SUB";

const FLAG_MORE = 0x01;
const FLAG_LONG = 0x02;
const FLAG_COMMAND = 0x04;

/** Parses tcp://host:port and ipc:///abs/path into net.connect options. */
export function parseEndpoint(endpoint: string): net.NetConnectOpts {
  if (endpoint.startsWith("ipc://")) {
    return { path: endpoint.slice("ipc://".length) };
  }
  const match = /^tcp:\/\/(\[[^\]]+\]|[^:]+):(\d+)$/.exec(endpoint);
  if (!match) {
    throw new Error(`Unsupported ZMQ endpoint: ${endpoint}`);
  }
  const host = match[1]!.replace(/^\[|\]$/g, "");
  return { host: host === "*" ? "127.0.0.1" : host, port: Number(match[2]) };
}

function greeting(): Buffer {
  const buf = Buffer.alloc(64);
  buf[0] = 0xff;
  buf[9] = 0x7f;
  buf[10] = 3; // major
  buf[11] = 0; // minor: 3.0, so peers use message-form subscriptions
  buf.write("NULL", 12, "ascii");
  buf[32] = 0; // as-server: no
  return buf;
}

function encodeFrame(body: Buffer, flags: number): Buffer {
  if (body.length > 255) {
    const head = Buffer.alloc(9);
    head[0] = flags | FLAG_LONG;
    head.writeBigUInt64BE(BigInt(body.length), 1);
    return Buffer.concat([head, body]);
  }
  return Buffer.concat([Buffer.from([flags, body.length]), body]);
}

function readyCommand(type: ZmtpSocketType): Buffer {
  const name = Buffer.from("READY", "ascii");
  const prop = Buffer.from("Socket-Type", "ascii");
  const value = Buffer.from(type, "ascii");
  const valueLen = Buffer.alloc(4);
  valueLen.writeUInt32BE(value.length);
  const body = Buffer.concat([
    Buffer.from([name.length]),
    name,
    Buffer.from([prop.length]),
    prop,
    valueLen,
    value,
  ]);
  return encodeFrame(body, FLAG_COMMAND);
}

/**
 * One connecting ZMTP socket that reconnects until closed. A PUB queues sends while it is
 * not connected (bounded); a SUB re-sends its subscriptions on every reconnect.
 */
export class ZmtpSocket extends EventEmitter {
  private sock?: net.Socket;
  private buf: Buffer = Buffer.alloc(0);
  private stage: "greeting" | "ready" | "open" = "greeting";
  private parts: Buffer[] = [];
  private closed = false;
  private connected = false;
  private readonly pending: Buffer[] = [];
  private readonly subscriptions = new Set<string>();
  private retryTimer?: NodeJS.Timeout;
  private keepAlive = true;

  constructor(
    readonly type: ZmtpSocketType,
    readonly endpoint: string,
    private readonly maxQueued = 10_000,
  ) {
    super();
  }

  /** Resolves once the handshake with the broker has finished. */
  connect(): Promise<void> {
    const ready = new Promise<void>((resolve) => this.once("ready", resolve));
    this.open();
    return ready;
  }

  /**
   * Whether this socket keeps the Node event loop alive. A CLI that only talks to the
   * broker during a model call turns this off between calls so it can exit.
   */
  setKeepAlive(keepAlive: boolean): void {
    this.keepAlive = keepAlive;
    if (keepAlive) {
      this.sock?.ref();
    } else {
      this.sock?.unref();
    }
  }

  get isConnected(): boolean {
    return this.connected;
  }

  private open(): void {
    if (this.closed) {
      return;
    }
    this.buf = Buffer.alloc(0);
    this.stage = "greeting";
    this.parts = [];
    const sock = net.connect(parseEndpoint(this.endpoint));
    this.sock = sock;
    if (!this.keepAlive) {
      sock.unref();
    }
    sock.setNoDelay?.(true);
    sock.on("connect", () => {
      sock.write(greeting());
      sock.write(readyCommand(this.type));
    });
    sock.on("data", (chunk: Buffer) => this.onData(chunk));
    sock.on("error", (error) => this.emit("transport_error", error));
    sock.on("close", () => {
      this.connected = false;
      if (!this.closed) {
        this.retryTimer = setTimeout(() => this.open(), 200);
        this.retryTimer.unref?.();
      }
    });
  }

  private onData(chunk: Buffer): void {
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    for (;;) {
      if (this.stage === "greeting") {
        if (this.buf.length < 64) {
          return;
        }
        if (this.buf[0] !== 0xff || this.buf[9] !== 0x7f || (this.buf[10] ?? 0) < 3) {
          this.sock?.destroy(new Error("Peer does not speak ZMTP 3"));
          return;
        }
        this.buf = this.buf.subarray(64);
        this.stage = "ready";
        continue;
      }
      if (this.buf.length < 2) {
        return;
      }
      const flags = this.buf[0]!;
      let size: number;
      let headLen: number;
      if (flags & FLAG_LONG) {
        if (this.buf.length < 9) {
          return;
        }
        size = Number(this.buf.readBigUInt64BE(1));
        headLen = 9;
      } else {
        size = this.buf[1]!;
        headLen = 2;
      }
      if (this.buf.length < headLen + size) {
        return;
      }
      const body = Buffer.from(this.buf.subarray(headLen, headLen + size));
      this.buf = this.buf.subarray(headLen + size);
      if (flags & FLAG_COMMAND) {
        this.onCommand(body);
        continue;
      }
      this.parts.push(body);
      if (!(flags & FLAG_MORE)) {
        const frames = this.parts;
        this.parts = [];
        // A PUB receives the subscriptions of its peers; it sends everything, so it ignores them.
        if (this.type === "SUB") {
          this.emit("message", frames);
        }
      }
    }
  }

  private onCommand(body: Buffer): void {
    const nameLen = body[0] ?? 0;
    const name = body.subarray(1, 1 + nameLen).toString("ascii");
    if (name === "READY" && this.stage === "ready") {
      this.stage = "open";
      this.connected = true;
      for (const prefix of this.subscriptions) {
        this.writeMessage([Buffer.concat([Buffer.from([1]), Buffer.from(prefix)])]);
      }
      const queued = this.pending.splice(0);
      for (const data of queued) {
        this.sock?.write(data);
      }
      this.emit("ready");
    } else if (name === "ERROR") {
      this.sock?.destroy(new Error(`ZMTP peer error: ${body.subarray(1 + nameLen).toString()}`));
    }
    // PING/PONG and other commands are not used by the broker's defaults.
  }

  private writeMessage(frames: Buffer[]): void {
    const encoded = Buffer.concat(
      frames.map((frame, index) => encodeFrame(frame, index < frames.length - 1 ? FLAG_MORE : 0)),
    );
    if (this.connected && this.sock) {
      this.sock.write(encoded);
    } else if (this.pending.length < this.maxQueued) {
      this.pending.push(encoded);
    }
  }

  /** Sends one multipart message (PUB). */
  send(frames: (Buffer | string)[]): void {
    if (this.type !== "PUB") {
      throw new Error("send() is for PUB sockets");
    }
    this.writeMessage(frames.map((f) => (typeof f === "string" ? Buffer.from(f) : f)));
  }

  /** Adds a topic-prefix subscription (SUB). */
  subscribe(prefix: string): void {
    if (this.type !== "SUB") {
      throw new Error("subscribe() is for SUB sockets");
    }
    if (this.subscriptions.has(prefix)) {
      return;
    }
    this.subscriptions.add(prefix);
    if (this.connected) {
      this.writeMessage([Buffer.concat([Buffer.from([1]), Buffer.from(prefix)])]);
    }
  }

  close(): void {
    this.closed = true;
    clearTimeout(this.retryTimer);
    this.sock?.end();
    this.sock?.destroy();
  }
}
