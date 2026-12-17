# Captures real response bodies from the llmobs API (in process, with the demo day and the three
# offline runs preloaded) into api_bodies.json, so the UI tests run against what the API returns.
#
#   cd frontend && ../.venv/bin/python tests/fixtures/capture_bodies.py
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2]))  # the llmobs project root

from fastapi.testclient import TestClient  # noqa: E402
from llmobs.api import create_app  # noqa: E402
from llmobs.cli import preload_demo  # noqa: E402
from llmobs.platform import Platform  # noqa: E402
from llmobs.settings import Settings  # noqa: E402


def main() -> None:
    platform = Platform.build(Settings.from_env({}))
    preload_demo(platform)
    c = TestClient(create_app(platform))
    traces = c.get("/v1/traces", params={"limit": 20}).json()
    errors = c.get("/v1/traces", params={"status": "ERROR", "limit": 5}).json()
    support = next(t for t in traces["traces"] if t["app"] == "support-bot")
    bodies = {
        "readyz": c.get("/readyz").json(),
        "summary_1h_model": c.get("/v1/metrics/summary", params={"window": "1h", "group_by": "model"}).json(),
        "summary_1d_route": c.get("/v1/metrics/summary", params={"window": "1d", "group_by": "route"}).json(),
        "traces": traces,
        "traces_error": errors,
        "trace_support": c.get(f"/v1/traces/{support['trace_id']}").json(),
        "trace_error": c.get(f"/v1/traces/{errors['traces'][0]['trace_id']}").json(),
        "alerts": c.get("/v1/alerts").json(),
        "runs": c.get("/v1/offline/runs").json(),
        "run_lite": c.get("/v1/offline/runs/offline-lite").json(),
        "compare_good": c.get(
            "/v1/offline/compare", params={"baseline": "offline-pro", "candidate": "offline-lite-v2"}
        ).json(),
        "compare_bad": c.get(
            "/v1/offline/compare", params={"baseline": "offline-pro", "candidate": "offline-lite"}
        ).json(),
    }
    (HERE / "api_bodies.json").write_text(json.dumps(bodies, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
