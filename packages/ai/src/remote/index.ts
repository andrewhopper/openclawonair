// File UUID: 3f1d2a8e-6c4b-4f0a-9e57-2b8d6a1c9e04
/**
 * Node-only entry: run OpenClaw's model inference on a remote executor through the
 * Overwatch message broker. `installOverwatchInference()` takes inference out of this
 * process; `startInferenceExecutor()` is the worker that runs it.
 */
import { getRemoteInferenceProvider, setRemoteInferenceProvider } from "../stream.js";
import {
  createOverwatchInferenceClient,
  type OverwatchInferenceClient,
  type OverwatchInferenceClientOptions,
} from "./inference-client.js";

export * from "./agentd.js";
export * from "./inference-client.js";
export * from "./inference-executor.js";
export * from "./inference-protocol.js";
export * from "./overwatch-bus.js";
export { ZmtpSocket, parseEndpoint } from "./zmtp.js";
export { getRemoteInferenceProvider };

/** OPENCLAW_INFERENCE=overwatch turns remote inference on for the whole process. */
export function remoteInferenceRequested(env: NodeJS.ProcessEnv = process.env): boolean {
  return (env.OPENCLAW_INFERENCE ?? "").trim().toLowerCase() === "overwatch";
}

let installed: OverwatchInferenceClient | undefined;

/** Routes every model call in this process to an executor on the Overwatch broker. */
export function installOverwatchInference(
  options: OverwatchInferenceClientOptions = {},
): OverwatchInferenceClient {
  installed ??= createOverwatchInferenceClient(options);
  setRemoteInferenceProvider(installed);
  return installed;
}

export function uninstallOverwatchInference(): void {
  setRemoteInferenceProvider(undefined);
  installed?.close();
  installed = undefined;
}
