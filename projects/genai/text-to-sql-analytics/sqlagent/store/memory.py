# Author: Animesh Kumar Dubey

"""In-memory application store (offline tests, the smoke run, single-process demos)."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from typing import Any

from .base import Candidate, EvalRun, FeedbackResult, QueryLogEntry


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


class MemoryAppStore:
    backend = "memory"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.queries: dict[str, QueryLogEntry] = {}
        self.feedback: dict[str, dict[str, Any]] = {}
        self._candidates: dict[int, Candidate] = {}
        self._runs: list[EvalRun] = []

    def record_query(self, entry: QueryLogEntry) -> bool:
        with self._lock:
            if entry.event_id in self.queries or any(q.query_id == entry.query_id for q in self.queries.values()):
                return False
            self.queries[entry.event_id] = entry
            return True

    def history(self, user_id: str | None = None, limit: int = 50, tenant: str | None = None) -> list[QueryLogEntry]:
        with self._lock:
            rows = [
                q
                for q in self.queries.values()
                if (user_id is None or q.user_id == user_id) and (tenant is None or q.tenant == tenant)
            ]
        return sorted(rows, key=lambda q: (q.occurred_at, q.event_id), reverse=True)[:limit]

    def record_feedback(self, event: dict[str, Any], validation: str, valid: bool) -> FeedbackResult:
        with self._lock:
            if event["event_id"] in self.feedback:
                return FeedbackResult(False)
            self.feedback[event["event_id"]] = dict(event)
            sql = event.get("corrected_sql") or (event.get("sql") if event["rating"] == "up" else None)
            if not sql:
                return FeedbackResult(True)
            candidate = Candidate(
                candidate_id=len(self._candidates) + 1,
                feedback_event_id=event["event_id"],
                question=event["question"],
                sql=sql,
                source="correction" if event.get("corrected_sql") else "thumbs_up",
                status="pending" if valid else "rejected",
                validation=validation,
                reviewed_by=None if valid else "guard",
                reviewed_at=None if valid else _now(),
                created_at=_now(),
            )
            self._candidates[candidate.candidate_id] = candidate
            return FeedbackResult(True, candidate)

    def candidates(self, status: str | None = "pending", limit: int = 100) -> list[Candidate]:
        with self._lock:
            rows = [c for c in self._candidates.values() if status is None or c.status == status]
        return sorted(rows, key=lambda c: c.candidate_id)[:limit]

    def review(self, candidate_id: int, approve: bool, reviewer: str) -> Candidate:
        with self._lock:
            candidate = self._candidates.get(candidate_id)
            if candidate is None:
                raise LookupError(f"no candidate {candidate_id}")
            if candidate.status != "pending":
                raise ValueError(f"candidate {candidate_id} is already {candidate.status}")
            candidate.status = "approved" if approve else "rejected"
            candidate.reviewed_by = reviewer
            candidate.reviewed_at = _now()
            return candidate

    def save_eval_run(self, generator: str, summary: dict[str, Any], report: dict[str, Any]) -> int:
        with self._lock:
            run = EvalRun(len(self._runs) + 1, generator, summary, report, _now())
            self._runs.append(run)
            return run.run_id

    def latest_eval_run(self) -> EvalRun | None:
        with self._lock:
            return self._runs[-1] if self._runs else None

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        return None
