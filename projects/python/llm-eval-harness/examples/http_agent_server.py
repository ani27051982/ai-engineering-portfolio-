# Author: Animesh Kumar Dubey

"""Tiny HTTP wrapper around the demo agent, to try the HTTP target against a real endpoint.

    python examples/http_agent_server.py --port 8085 [--variant good|regressed]
    python -m evalh run suites/support_agent.yaml --target http://127.0.0.1:8085/chat

Uses only the standard library plus this repository's evalh package.
"""

from __future__ import annotations

import argparse
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from evalh.suite import CaseInput  # noqa: E402
from evalh.targets import SupportAgent  # noqa: E402


def make_handler(agent: SupportAgent) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            if self.path != "/chat":
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            trace = agent.run(CaseInput(message=body["message"], context=body.get("context") or {}),
                              int(body.get("seed", 0)))
            payload = {
                "output": trace.output,
                "tool_calls": [{"name": c.name, "args": c.args} for c in trace.tool_calls],
                "usage": {"input_tokens": trace.input_tokens, "output_tokens": trace.output_tokens},
                "messages": trace.messages,
            }
            data = json.dumps(payload).encode()
            self.send_response(200 if not trace.error else 500)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args) -> None:  # keep the console quiet
            pass

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8085)
    parser.add_argument("--variant", choices=["good", "regressed"], default="good")
    args = parser.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(SupportAgent(args.variant)))
    print(f"demo agent ({args.variant}) listening on http://127.0.0.1:{args.port}/chat")
    server.serve_forever()


if __name__ == "__main__":
    main()
