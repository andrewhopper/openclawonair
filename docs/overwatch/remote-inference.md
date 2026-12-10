<!-- File UUID: b507dd13-26b1-4b12-a3f6-e5af619ea74c -->

# Remote inference over the Overwatch broker

Set `OPENCLAW_INFERENCE=overwatch` and OpenClaw makes no model calls itself. Every
call goes to an inference executor through the Overwatch message broker (overwatchd),
and the executor is the only process that holds a provider key.

```
openclaw CLI ──inference.request.<worker>──▶ broker ──▶ executor ──▶ model API
     ▲                                                     │
     └────────── inference.event.<client>.<seq> ◀── broker ◀┘
```

## What changed

| Where                                                   | Change                                                                                                                                |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/ai/src/stream.ts`                             | `setRemoteInferenceProvider()`; `resolveApiProvider` returns it first. `createLocalLlmRuntime()` ignores it (the executor uses that). |
| `src/agents/embedded-agent-runner/stream-resolution.ts` | The CLI's own runner picks the remote provider before any local transport (strategy `overwatch-remote`).                              |
| `src/agents/sessions/model-registry-runtime.ts`         | Installs the remote provider when `OPENCLAW_INFERENCE=overwatch`.                                                                     |
| `packages/ai/src/remote/`                               | ZMTP 3.0 client, broker bus, wire protocol, client, executor, agentd e-stop check. Exported as `@openclaw/ai/remote`.                 |
| `scripts/overwatch/`                                    | `inference-executor.ts` (worker), `agent-demo.ts`, `estop.ts`.                                                                        |

## Topics

| Topic                               | From                   | Body                                                    |
| ----------------------------------- | ---------------------- | ------------------------------------------------------- |
| `inference.worker.hello`            | executor, every second | worker id, apis, inflight, max, e-stop state            |
| `inference.request.<worker_id>`     | client                 | model, context, options (no key, headers or signal)     |
| `inference.cancel.<worker_id>`      | client                 | request id                                              |
| `inference.event.<client_id>.<seq>` | executor               | seq 0 `accepted`, then the AssistantMessageEvent stream |

## Safety

- **Keys stay on the executor.** The client strips apiKey, headers, signal and
  callbacks. The executor adds its own key only for base URLs on its allowlist
  (`OPENCLAW_EXECUTOR_ALLOWED_BASE_URLS`); others are refused with `base_url_not_allowed`.
- **E-stop.** Before each call the executor asks agentd for this node's e-stop. When it
  is latched the call is refused with `overwatch_estop` and no model is called.
- **Errors are events.** Every failure reaches the agent as an error event
  (`no_inference_worker`, `aborted`, `overwatch_estop`, `busy`), never a throw.

## Run it

```bash
overwatchd &                                        # the broker
OPENCLAW_EXECUTOR_ALLOWED_BASE_URLS=http://127.0.0.1:8650/v1 \
  node --import ./scripts/tsx.mjs scripts/overwatch/inference-executor.ts &
OPENCLAW_INFERENCE=overwatch node openclaw.mjs agent exec "Run a command" --json
```

Tests: `npx vitest run -c vitest.overwatch-remote.config.ts`.

One-command demo (a scripted model, no API key): `python3 scripts/overwatch/demo/demo.py`.
Act 1 runs a turn through the broker; act 2 latches the e-stop and shows every call refused.

On a real Overwatch node, such as an ow-node LXC on Proxmox, run as root inside it:

```bash
curl -fsSL https://raw.githubusercontent.com/andrewhopper/openclawonair/overwatch/remote-inference/scripts/overwatch/proxmox-run.sh | bash
```

It installs Node 24 under `/opt/openclaw-overwatch` if needed, clones and builds this
branch, and runs the demo with the node's own `overwatchd`. The demo uses a throwaway
`OVERWATCH_HOME`, so the node's running daemon and its e-stop are not touched.

## Known limits

- The CLI retries a refused call a few times before it gives up (four refusals for one
  turn under e-stop). Marking `overwatch_estop` as not retryable is a follow-up.
- Plugin-owned provider streams (`providerStreamFn`) are also routed remotely; a
  plugin that needs local state in its stream will not work in this mode.
