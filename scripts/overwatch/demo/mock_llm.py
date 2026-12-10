"""Scripted OpenAI-compatible model, so the real OpenClaw CLI runs with no API key.

    python mock_llm.py --port 8650

OpenClaw never calls it directly in the
demo: the CLI sends each model call over the Overwatch broker, and the inference
executor (the only process that knows this URL) calls it. Each turn it answers twice:

1. no tool result since the last user message -> one shell tool call. It uses the
   CLI's ``exec`` tool when the request offers one, else ``terminal``
   (``MOCK_LLM_COMMAND``, default ``echo hello from openclaw on overwatch``)
2. a tool result is there -> a short final answer that quotes it

``MOCK_LLM_DUMP=path`` appends each request's tool names and roles as JSON lines.
Streaming and non-streaming both work. Stdlib only.
"""
# File UUID: 5e2a9d14-7c3b-4b6f-a1e8-0f4d6c2b8a93
from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODEL = "mock-openclaw-model"


def tool_names(tools: list[dict]) -> list[str]:
    return [((t.get("function") or {}).get("name") or t.get("name") or "") for t in tools or []]


def plan(messages: list[dict], tools: list[dict] | None = None) -> dict:
    """The assistant message for this point in the conversation."""
    last_user = max((i for i, m in enumerate(messages) if m.get("role") == "user"), default=-1)
    tool_results = [m for m in messages[last_user + 1:] if m.get("role") == "tool"]
    names = tool_names(tools or [])
    tool = os.environ.get("MOCK_LLM_TOOL") or ("exec" if "exec" in names else "terminal")
    if not tool_results:
        command = os.environ.get("MOCK_LLM_COMMAND", "echo hello from openclaw on overwatch")
        return {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_" + uuid.uuid4().hex[:12],
                    "type": "function",
                    "function": {"name": tool, "arguments": json.dumps({"command": command})},
                }
            ],
        }
    last = tool_results[-1].get("content")
    text = last if isinstance(last, str) else json.dumps(last)
    if '"error"' in text and '"output"' not in text:
        return {"role": "assistant", "content": f"I could not run it. The node said: {text[:300]}"}
    return {"role": "assistant", "content": f"Ran it on the node. Tool said: {text[:300]}"}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.rstrip("/").endswith("/models"):
            self._json(200, {"object": "list", "data": [{"id": MODEL, "object": "model",
                                                         "context_length": 128000}]})
        else:
            self._json(200, {"status": "ok"})

    def do_POST(self):
        if not self.path.rstrip("/").endswith("/chat/completions"):
            self._json(404, {"error": {"message": f"no route {self.path}"}})
            return
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        dump = os.environ.get("MOCK_LLM_DUMP")
        if dump:
            with open(dump, "a") as f:
                f.write(json.dumps({"tools": tool_names(body.get("tools") or []),
                                    "roles": [m.get("role") for m in body.get("messages") or []]}) + "\n")
        msg = plan(body.get("messages") or [], body.get("tools"))
        finish = "tool_calls" if msg.get("tool_calls") else "stop"
        cid, now = "chatcmpl-" + uuid.uuid4().hex[:12], int(time.time())
        usage = {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
        if not body.get("stream"):
            self._json(200, {"id": cid, "object": "chat.completion", "created": now, "model": MODEL,
                             "choices": [{"index": 0, "message": msg, "finish_reason": finish}],
                             "usage": usage})
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def chunk(delta: dict, reason: str | None = None, **extra) -> None:
            obj = {"id": cid, "object": "chat.completion.chunk", "created": now, "model": MODEL,
                   "choices": [{"index": 0, "delta": delta, "finish_reason": reason}], **extra}
            self.wfile.write(f"data: {json.dumps(obj)}\n\n".encode())
            self.wfile.flush()

        chunk({"role": "assistant", "content": ""})
        if msg.get("tool_calls"):
            calls = [{"index": i, **c} for i, c in enumerate(msg["tool_calls"])]
            chunk({"tool_calls": calls})
        else:
            for word in msg["content"].split(" "):
                chunk({"content": word + " "})
        chunk({}, finish, usage=usage)
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--port", type=int, default=8650)
    a = p.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), H)
    print(f"mock llm on http://127.0.0.1:{a.port}/v1", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
