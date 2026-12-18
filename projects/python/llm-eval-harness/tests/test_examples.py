# Author: Animesh Kumar Dubey

"""The two example programs: the HTTP wrapper around the demo agent (driven over a real
socket) and the in-memory trend demo."""

from __future__ import annotations

import http.server
import json
import runpy
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path


EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def _post(url: str, body: dict) -> tuple[int, dict]:
    request = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, {}


def test_http_agent_server_answers_chat_and_404s_elsewhere():
    module = runpy.run_path(str(EXAMPLES / "http_agent_server.py"))
    from evalh.targets import SupportAgent

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), module["make_handler"](SupportAgent("good")))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        status, body = _post(base + "/chat", {"message": "Where is my order A1001?", "seed": 1})
        assert status == 200
        assert isinstance(body["output"], str) and body["output"]
        assert {"input_tokens", "output_tokens"} == set(body["usage"])
        assert all({"name", "args"} == set(call) for call in body["tool_calls"])
        assert _post(base + "/other", {})[0] == 404
    finally:
        server.shutdown()
        server.server_close()


def test_http_agent_server_main_starts_the_chosen_variant(monkeypatch, capsys):
    served = []
    monkeypatch.setattr(http.server.ThreadingHTTPServer, "serve_forever", lambda self: served.append(self))
    monkeypatch.setattr(sys, "argv", ["http_agent_server.py", "--port", "0", "--variant", "regressed"])
    runpy.run_path(str(EXAMPLES / "http_agent_server.py"), run_name="__main__")
    assert len(served) == 1
    served[0].server_close()
    assert "demo agent (regressed) listening on http://127.0.0.1:0/chat" in capsys.readouterr().out


def test_trend_demo_prints_the_trend_and_one_message_of_each_type(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["trend_demo.py", "--show-messages"])
    runpy.run_path(str(EXAMPLES / "trend_demo.py"), run_name="__main__")
    out = capsys.readouterr().out
    for sha in ("1111111", "2222222", "3333333"):
        assert sha in out
    assert "--- trial.requested" in out and "--- trial.completed" in out and "--- run.completed" in out
    assert "messages]" in out  # the trace messages are trimmed in the printed result

