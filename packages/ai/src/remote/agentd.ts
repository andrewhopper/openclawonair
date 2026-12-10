// File UUID: 00571c16-34e3-4ef4-8a91-aa0d401a1478
/**
 * agentd/v1 client (RFC 0008): one hello then one op over the node's unix socket.
 * Frames are a 4-byte big-endian length followed by JSON. Used by the inference executor
 * to refuse work while the node's Overwatch e-stop is latched.
 */
import net from "node:net";
import os from "node:os";
import path from "node:path";

const PROTOCOL = "agentd/v1";

/** Same rule as overwatch_broker.paths.agentd_socket. */
export function agentdSocketPath(env: NodeJS.ProcessEnv = process.env): string {
  if (env.OCP_AGENTD_SOCKET) {
    return env.OCP_AGENTD_SOCKET;
  }
  if (env.OVERWATCH_HOME) {
    return path.join(env.OVERWATCH_HOME, "agentd.sock");
  }
  if (process.platform === "darwin") {
    return path.join(os.homedir(), "Library", "Application Support", "ocp", "agentd.sock");
  }
  if (env.XDG_RUNTIME_DIR) {
    return path.join(env.XDG_RUNTIME_DIR, "ocp", "agentd.sock");
  }
  return path.join(os.homedir(), ".local", "state", "overwatch", "agentd.sock");
}

function frame(obj: Record<string, unknown>): Buffer {
  const body = Buffer.from(JSON.stringify(obj));
  const head = Buffer.alloc(4);
  head.writeUInt32BE(body.length);
  return Buffer.concat([head, body]);
}

/** Sends hello then `op`; resolves with the op's response. Rejects if agentd is not there. */
export function agentd(
  op: string,
  fields: Record<string, unknown> = {},
  { socketPath = agentdSocketPath(), timeoutMs = 1_500 } = {},
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const sock = net.connect({ path: socketPath });
    let buf = Buffer.alloc(0);
    const replies: Record<string, unknown>[] = [];
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error("agentd did not answer in time"));
    }, timeoutMs);
    const done = (error?: Error, value?: Record<string, unknown>) => {
      clearTimeout(timer);
      sock.destroy();
      if (error) {
        reject(error);
      } else {
        resolve(value ?? {});
      }
    };
    sock.on("error", (error) => done(error));
    sock.on("connect", () => {
      sock.write(
        frame({
          ocp: PROTOCOL,
          op: "hello",
          id: "1",
          accept: [PROTOCOL],
          client: { name: "openclaw-inference-executor", version: "0.1.0" },
        }),
      );
    });
    sock.on("data", (chunk: Buffer) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) {
          return;
        }
        const reply = JSON.parse(buf.subarray(4, 4 + len).toString()) as Record<string, unknown>;
        buf = buf.subarray(4 + len);
        replies.push(reply);
        if (replies.length === 1) {
          if (!reply.ok) {
            done(new Error(`agentd hello failed: ${JSON.stringify(reply)}`));
            return;
          }
          sock.write(frame({ ocp: PROTOCOL, op, id: "2", ...fields }));
        } else {
          done(undefined, reply);
          return;
        }
      }
    });
  });
}

export type EstopState = { latched: boolean; estopId?: string; reason?: string };

/**
 * The node's e-stop. `onError: "allow"` treats a missing overwatchd as not latched (the
 * same default as the Hermes plugin); "block" treats it as latched.
 */
export async function readEstop(
  onError: "allow" | "block" = "allow",
  socketPath = agentdSocketPath(),
): Promise<EstopState> {
  try {
    const status = await agentd("status", {}, { socketPath });
    const estop = (status.estop ?? {}) as Record<string, unknown>;
    return {
      latched: Boolean(estop.latched),
      estopId: typeof estop.estopId === "string" ? estop.estopId : undefined,
      reason: typeof estop.reason === "string" ? estop.reason : undefined,
    };
  } catch (error) {
    if (onError === "block") {
      return { latched: true, reason: `Overwatch could not be reached (${String(error)})` };
    }
    return { latched: false };
  }
}
