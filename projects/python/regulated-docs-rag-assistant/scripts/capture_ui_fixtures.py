# Captures real API response bodies for the Streamlit UI tests (frontend/tests/fixtures/
# api_bodies.json) by calling the API in process on the committed corpus.
#
# Author: Animesh Kumar Dubey

"""python -m scripts.capture_ui_fixtures"""

from __future__ import annotations

import json
import logging

from fastapi.testclient import TestClient

from regrag.api import create_app
from regrag.assistant import Assistant
from regrag.config import PROJECT_ROOT, KafkaSettings, Settings
from regrag.store import MemoryStore

OUT = PROJECT_ROOT / "frontend" / "tests" / "fixtures" / "api_bodies.json"


def main() -> None:
    logging.disable(logging.INFO)
    a = Assistant(Settings(kafka=KafkaSettings()).validate(), store=MemoryStore())
    a.ingest_folder()
    c = TestClient(create_app(a))
    answered = c.post("/v1/ask", json={"question": "How often are high risk customers reviewed?"}).json()
    refused = c.post("/v1/ask", json={"question": "Should we refund this customer's disputed payment?"}).json()
    q = "chargeback time limit"
    bodies = {
        "health": c.get("/healthz").json(),
        "documents": c.get("/v1/documents").json(),
        "section": c.get("/v1/documents/kyc-cdd-policy/versions/3.1/sections/3.2").json(),
        "ask_answered": answered,
        "ask_refused": refused,
        "search_hybrid": c.post("/v1/search", json={"query": q, "k": 5, "mode": "hybrid"}).json(),
        "search_bm25": c.post("/v1/search", json={"query": q, "k": 5, "mode": "bm25"}).json(),
        "search_dense": c.post("/v1/search", json={"query": q, "k": 5, "mode": "dense"}).json(),
        "audit_recent": c.get("/v1/audit?limit=20").json(),
        "stats": c.get("/v1/stats").json(),
        "eval_good": c.post("/v1/eval/run", json={"config": "good"}).json(),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(bodies, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {OUT.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
