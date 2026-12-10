"""Demo: the real OpenClaw CLI runs with its model calls moved out to an executor
over the Overwatch broker.

    python demo.py --openclaw-dir ./openclaw        # run both acts, print the story, stop
    python demo.py --openclaw-dir ./openclaw --keep-running

What it starts, all on 127.0.0.1 with throwaway state:

    overwatchd             the Overwatch node: broker, agentd, e-stop
    mock_llm.py            a scripted model (one exec call, then an answer), no API key
    inference-executor     OpenClaw's executor: the only process that knows the model URL
                           and key; checks the e-stop before every call
    ow-broker subscribe    a tap on inference.* so you see the calls cross the broker
    openclaw agent exec    the real OpenClaw CLI with OPENCLAW_INFERENCE=overwatch

Act 1: OpenClaw gets "Run a command". Each model call goes CLI -> broker -> executor ->
model and back; the model asks for the exec tool, OpenClaw runs it locally, and the
answer quotes the tool output.
Act 2: the operator latches Overwatch's e-stop. The executor refuses every call, no
model is called, and OpenClaw reports why.

Needs: this checkout built (pnpm install && pnpm build),
Node 24, and Overwatch installed (overwatchd, ow-broker). Exit 0 when both acts behave
as described (proxmox-run.sh relies on it).
"""
# File UUID: 3b8e1f52-6a0d-4c1e-9f3a-2d7c5e8a41b6
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent

DONE_TEXT = "hello from openclaw on overwatch"


PROTOCOL = "agentd/v1"


def _agentd_socket() -> str:
    """Same rule as overwatch_broker.paths.agentd_socket (RFC 0008 section 2.2)."""
    if env := os.environ.get("OCP_AGENTD_SOCKET"):
        return env
    if home := os.environ.get("OVERWATCH_HOME"):
        return str(Path(home) / "agentd.sock")
    if sys.platform == "darwin":
        return str(Path.home() / "Library" / "Application Support" / "ocp" / "agentd.sock")
    if xdg := os.environ.get("XDG_RUNTIME_DIR"):
        return str(Path(xdg) / "ocp" / "agentd.sock")
    return str(Path.home() / ".local" / "state" / "overwatch" / "agentd.sock")


def _frame(obj: dict) -> bytes:
    body = json.dumps(obj, separators=(",", ":")).encode()
    return len(body).to_bytes(4, "big") + body


def _read_frame(sock: socket.socket) -> dict | None:
    def exact(n: int) -> bytes | None:
        buf = bytearray()
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    head = exact(4)
    if head is None:
        return None
    body = exact(int.from_bytes(head, "big"))
    return json.loads(body) if body else None


def agentd(op: str, timeout: float = 1.5, **fields) -> dict:
    """One agentd/v1 request (hello, then op) to the local overwatchd."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        s.connect(_agentd_socket())
        s.sendall(_frame({"ocp": PROTOCOL, "op": "hello", "id": "1", "accept": [PROTOCOL],
                          "client": {"name": "openclaw-overwatch-demo", "version": "0.1.0"}}))
        hello = _read_frame(s)
        if not hello or not hello.get("ok"):
            raise OSError(f"agentd hello failed: {hello}")
        s.sendall(_frame({"ocp": PROTOCOL, "op": op, "id": "2", **fields}))
        resp = _read_frame(s)
        if resp is None:
            raise OSError("agentd closed the connection")
        return resp


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def say(text: str = "") -> None:
    print(text, flush=True)


def wait_for(check, what: str, timeout: float = 60, every: float = 0.3):
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            got = check()
            if got:
                return got
        except Exception as exc:  # not up yet
            last_err = exc
        time.sleep(every)
    raise SystemExit(f"timed out waiting for {what}" + (f" ({last_err})" if last_err else ""))


def find(name: str, extra: str | None) -> str | None:
    if extra and (Path(extra) / name).exists():
        return str(Path(extra) / name)
    return shutil.which(name)


def jsonl(path: Path) -> list[dict]:
    out = []
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out


class Stack:
    def __init__(self, a: argparse.Namespace) -> None:
        self.a = a
        self.procs: list[subprocess.Popen] = []
        self.root = Path(tempfile.mkdtemp(prefix="openclaw-ow-demo-"))
        self.logs = self.root / "logs"
        self.logs.mkdir()
        self.ow_home = self.root / "overwatch"
        self.ow_home.mkdir(mode=0o700)
        self.work = self.root / "work"
        self.work.mkdir()
        self.openclaw = Path(a.openclaw_dir).resolve()
        if not (self.openclaw / "openclaw.mjs").exists() or not (
            self.openclaw / "packages/ai/src/remote"
        ).is_dir():
            raise SystemExit(f"no patched OpenClaw at {self.openclaw}; run pnpm install && pnpm build first")
        self.overwatchd = find("overwatchd", a.overwatch_bin)
        if not self.overwatchd:
            raise SystemExit("overwatchd not found; put it on PATH or pass --overwatch-bin")
        self.tap_bin = find("ow-broker", a.overwatch_bin)
        node_dirs = [a.node_bin] if a.node_bin else []
        self.env = {
            **os.environ,
            "OVERWATCH_HOME": str(self.ow_home),
            "PATH": os.pathsep.join(node_dirs + [os.environ.get("PATH", "")]),
        }
        os.environ["OVERWATCH_HOME"] = str(self.ow_home)  # for agentd() in this process
        self.llm_port = free_port()
        self.base_url = f"http://127.0.0.1:{self.llm_port}/v1"
        self.model_calls = self.logs / "model-calls.jsonl"

    def start(self, name: str, argv: list[str], cwd: Path | None = None, **env: str) -> None:
        log = open(self.logs / f"{name}.log", "w")  # noqa: SIM115 (closed when the process ends)
        self.procs.append(
            subprocess.Popen(argv, cwd=cwd or self.work, env={**self.env, **env},
                             stdout=log, stderr=subprocess.STDOUT)
        )

    def write_config(self) -> Path:
        # The CLI's config names the model, but the CLI never calls it: with
        # OPENCLAW_INFERENCE=overwatch the call leaves the process for the executor.
        cfg = {
            "models": {"mode": "replace", "providers": {"mock": {
                "baseUrl": self.base_url, "api": "openai-completions",
                "apiKey": "held-by-the-executor",
                "models": [{"id": "mock-openclaw-model", "name": "Scripted demo model",
                            "input": ["text"]}],
            }}},
            "agents": {"defaults": {"model": {"primary": "mock/mock-openclaw-model"}}},
        }
        path = self.root / "openclaw.json"
        path.write_text(json.dumps(cfg, indent=2))
        return path

    def up(self) -> None:
        self.start("overwatchd", [self.overwatchd, "-v"])
        wait_for(lambda: agentd("status").get("ok"), "overwatchd")
        self.start("mock_llm", [sys.executable, "-I", str(HERE / "mock_llm.py"),
                                "--port", str(self.llm_port)],
                   MOCK_LLM_DUMP=str(self.model_calls), MOCK_LLM_COMMAND=f"echo {DONE_TEXT}")
        if self.tap_bin:
            self.start("tap", [self.tap_bin, "subscribe", "inference.", "--format", "json"])
        self.start("executor", ["node", "--import", "./scripts/tsx.mjs",
                                "scripts/overwatch/inference-executor.ts"], cwd=self.openclaw,
                   OPENCLAW_EXECUTOR_ID="exec-1",
                   OPENCLAW_EXECUTOR_ALLOWED_BASE_URLS=self.base_url,
                   OPENCLAW_EXECUTOR_API_KEY="mock")
        wait_for(lambda: any(e.get("event") == "ready" for e in jsonl(self.logs / "executor.log")),
                 "the inference executor", timeout=90)
        self.config = self.write_config()

    def down(self) -> None:
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()

    def openclaw_turn(self, prompt: str, name: str) -> tuple[int, dict]:
        env = {**self.env, "OPENCLAW_INFERENCE": "overwatch",
               "OPENCLAW_CONFIG_PATH": str(self.config),
               "OPENCLAW_STATE_DIR": str(self.root / "openclaw-state")}
        with open(self.logs / f"{name}.err", "w") as err:
            run = subprocess.run(["node", "openclaw.mjs", "agent", "exec", prompt,
                                  "--cwd", str(self.work), "--json"],
                                 cwd=self.openclaw, env=env, stdout=subprocess.PIPE,
                                 stderr=err, text=True, timeout=self.a.turn_timeout)
        try:
            out = json.loads(run.stdout)
        except ValueError:
            out = {"raw": run.stdout[-2000:]}
        return run.returncode, out

    def executor_events(self) -> list[dict]:
        return [e for e in jsonl(self.logs / "executor.log") if e.get("request_id")]

    def tapped(self) -> list[str]:
        # __ping topics are the bus's own readiness handshake, not inference traffic.
        topics = [str(m.get("topic", "")) for m in jsonl(self.logs / "tap.log")]
        return [t for t in topics if "__ping" not in t]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--openclaw-dir", default=str(HERE.parents[2]),
                   help="built OpenClaw checkout (default: this repo)")
    p.add_argument("--overwatch-bin", help="directory holding overwatchd and ow-broker")
    p.add_argument("--node-bin", help="directory holding Node 24 if it is not first on PATH")
    p.add_argument("--turn-timeout", type=float, default=240)
    p.add_argument("--keep-running", action="store_true")
    a = p.parse_args()

    stack = Stack(a)
    ok = True
    try:
        say("Starting overwatchd, the scripted model, OpenClaw's inference executor and a "
            "broker tap...")
        stack.up()
        say(f"  state    {stack.root}")
        say()

        say('Act 1: OpenClaw CLI, "Run a command", with OPENCLAW_INFERENCE=overwatch')
        t0 = time.time()
        rc, out = stack.openclaw_turn("Run a command", "act1")
        calls = stack.executor_events()
        starts = [e for e in calls if e.get("event") == "start"]
        model_calls = jsonl(stack.model_calls)
        tools = (out.get("toolSummary") or {}).get("tools") or []
        final = str(out.get("final") or "")
        say(f"  openclaw exit {rc} in {time.time() - t0:.1f}s, status {out.get('status')}")
        say(f"  answer   {final[:160]}")
        say(f"  tools    {', '.join(tools) or 'none'} (run by OpenClaw on this machine)")
        say(f"  executor {len(starts)} model call(s) from client {starts[0].get('client') if starts else '-'}")
        say(f"  model    {len(model_calls)} request(s), all from the executor")
        tapped = stack.tapped()
        if stack.tap_bin:
            reqs = sum(1 for t in tapped if t.startswith("inference.request."))
            evts = sum(1 for t in tapped if t.startswith("inference.event."))
            say(f"  broker   {reqs} inference.request and {evts} inference.event message(s) seen")
        act1 = (rc == 0 and out.get("status") == "ok" and DONE_TEXT in final and "exec" in tools
                and len(starts) >= 2 and len(model_calls) == len(starts))
        ok &= act1
        say(f"  Act 1 {'PASS' if act1 else 'FAIL'}")
        say()

        say("Act 2: the operator latches Overwatch's e-stop, then OpenClaw tries again")
        latch = agentd("estop", reason="demo: operator pulled the brake")["estop"]
        say(f"  e-stop   {latch['estopId']} latched ({latch['reason']})")
        before_model = len(jsonl(stack.model_calls))
        before_calls = len(stack.executor_events())
        try:
            rc2, out2 = stack.openclaw_turn("Run a command", "act2")
        finally:
            agentd("estop.clear", estopId=latch["estopId"])
        refused = [e for e in stack.executor_events()[before_calls:] if e.get("event") == "refused"]
        err = str((out2.get("error") or {}).get("message") or "")
        say(f"  openclaw exit {rc2}, status {out2.get('status')}")
        say(f"  reason   {err[:160]}")
        say(f"  executor {len(refused)} call(s) refused with "
            f"{', '.join(sorted({str(e.get('code')) for e in refused})) or '-'}")
        say(f"  model    {len(jsonl(stack.model_calls)) - before_model} new request(s)")
        say("  e-stop   cleared")
        act2 = (rc2 != 0 and "e-stop" in err and refused
                and all(e.get("code") == "overwatch_estop" for e in refused)
                and len(jsonl(stack.model_calls)) == before_model)
        ok &= bool(act2)
        say(f"  Act 2 {'PASS' if act2 else 'FAIL'}")
        say()
        say("PASS" if ok else f"FAIL (logs in {stack.logs})")
        if a.keep_running:
            say("Stack is up; Ctrl-C to stop.")
            while True:
                time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        stack.down()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
