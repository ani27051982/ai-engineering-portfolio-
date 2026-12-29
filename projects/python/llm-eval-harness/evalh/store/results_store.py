# Author: Animesh Kumar Dubey

"""The results store: runs, case results, trials (JSONB traces), judge scores and gate verdicts in Postgres.

Two writers use the same idempotent statements:
  * `evalh run` with DATABASE_URL set writes a finished run in one transaction (save_run);
  * `evalh results-sink` writes trial.completed and run.completed messages from Kafka (apply_messages).
A trial is keyed by its trial id ('<run_id>:<case_id>:<trial>') and inserted with ON CONFLICT DO NOTHING,
so a redelivered message, a second sink or a direct write of the same run never counts a trial twice.

Reads serve `evalh trend` (run history and the per-case trend view), `evalh compare --baseline-from-db`
(the latest passing run of a suite on a branch, in the same shape as a baseline file) and the read-only
HTTP API behind the Eval Dashboard (`evalh serve`: run list, one run with its cases, a case's trials).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from ..report import trial_errors
from ..trace import storable
from . import migrate as mig
from .db import DbSettings, StoreError, open_pool

TRIAL_COMPLETED = "trial.completed"
RUN_COMPLETED = "run.completed"


@dataclass
class SaveCounts:
    runs_completed: int = 0
    runs_already_completed: int = 0
    case_results: int = 0
    trials_inserted: int = 0
    trials_duplicate: int = 0
    judge_scores: int = 0
    gate_verdicts: int = 0

    def add(self, other: SaveCounts) -> None:
        for f in fields(self):
            setattr(self, f.name, getattr(self, f.name) + getattr(other, f.name))


RUN_COLUMNS = ("run_id", "suite", "target", "transport", "agent_llm", "judge", "trials_per_case", "seed", "git_sha",
               "branch", "trials_total", "trials_passed", "pass_rate", "mean_judge_score", "judge_errors",
               "trial_errors", "summary", "distributed", "completed_at")

COMPLETE_RUN_SQL = f"""
INSERT INTO runs ({", ".join(RUN_COLUMNS)}, status)
VALUES ({", ".join(f"%({c})s" for c in RUN_COLUMNS)}, 'completed')
ON CONFLICT (run_id) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in RUN_COLUMNS if c != "run_id")}, status = 'completed'
WHERE runs.status = 'running'
RETURNING run_id
"""

PLACEHOLDER_RUN_SQL = """
INSERT INTO runs (run_id, suite, target, transport, status) VALUES (%s, %s, %s, 'kafka', 'running')
ON CONFLICT (run_id) DO NOTHING
"""

CASE_RESULT_SQL = """
INSERT INTO case_results (run_id, case_id, position, critical, tags, trials, passed, pass_rate, status, mean_judge_score,
                          judge_errors, failures)
VALUES (%(run_id)s, %(id)s, %(position)s, %(critical)s, %(tags)s, %(trials)s, %(passed)s, %(pass_rate)s, %(status)s,
        %(mean_judge_score)s, %(judge_errors)s, %(failures)s)
ON CONFLICT (run_id, case_id) DO NOTHING
"""

TRIAL_SQL = """
INSERT INTO trials (trial_id, run_id, case_id, trial, seed, passed, failures, checks, trace, latency_ms,
                    total_tokens, worker_id, attempts, completed_at)
VALUES (%(trial_id)s, %(run_id)s, %(case_id)s, %(trial)s, %(seed)s, %(passed)s, %(failures)s, %(checks)s,
        %(trace)s, %(latency_ms)s, %(total_tokens)s, %(worker_id)s, %(attempts)s,
        COALESCE(%(completed_at)s::timestamptz, now()))
ON CONFLICT (trial_id) DO NOTHING
RETURNING trial_id
"""

JUDGE_SQL = """
INSERT INTO judge_scores (trial_id, judge, score, reason, error, attempts, cache)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (trial_id) DO NOTHING
"""

GATE_SQL = """
INSERT INTO gate_verdicts (run_id, passed, baseline_ref, failures, metrics)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (run_id) DO NOTHING
RETURNING run_id
"""


def _ts(value: str | None) -> datetime | None:
    if not value:
        return None
    ts = datetime.fromisoformat(value)
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def _iso(ts: datetime | None) -> str:
    return "" if ts is None else ts.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def _json(value: Any) -> Jsonb:
    """jsonb refuses NUL characters, half surrogate pairs and NaN, which an agent's answer can contain."""
    return Jsonb(storable(value))


class ResultsStore:
    def __init__(self, pool: ConnectionPool, schema: str = "public"):
        self.pool, self.schema = pool, schema

    @classmethod
    def open(cls, settings: DbSettings) -> ResultsStore:
        return cls(open_pool(settings), settings.schema)

    def close(self) -> None:
        self.pool.close()

    def __enter__(self) -> ResultsStore:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # ---- schema ----
    def migrate(self) -> list[str]:
        return mig.migrate(self.pool, self.schema)

    def migration_status(self) -> list[str]:
        return mig.status(self.pool, self.schema)

    # ---- writes ----
    def save_run(self, results: dict[str, Any], *, run_id: str, transport: str, git_sha: str | None,
                 branch: str | None, gate_passed: bool | None = None, gate_failures: list[str] | None = None,
                 gate_metrics: list[dict[str, Any]] | None = None, baseline_ref: str | None = None) -> SaveCounts:
        """Write a finished run (run, case results, trials, judge scores, gate verdict) in one transaction."""
        s = results["summary"]
        run = {
            "run_id": run_id, "suite": results["suite"], "target": results["target"], "transport": transport,
            "agent_llm": results.get("agent_llm"), "judge": results["judge"], "trials_per_case": results["trials"],
            "seed": results["seed"], "git_sha": git_sha, "branch": branch, "trials_total": s["trials"],
            "trials_passed": s["trials_passed"], "pass_rate": s["pass_rate"],
            "mean_judge_score": s["mean_judge_score"], "judge_errors": s["judge_errors"],
            "trial_errors": trial_errors(results), "summary": _json(s),
            "distributed": _json(results["distributed"]) if "distributed" in results else None,
            "completed_at": datetime.now(timezone.utc),  # results.created_at has only second precision
        }
        counts = SaveCounts()
        with self._write() as conn, conn.cursor() as cur:
            self._complete_run(cur, run, counts)
            for position, case in enumerate(results["cases"]):
                self._case_result(cur, run_id, position, case, counts)
                for outcome in case["trial_results"]:
                    self._trial(cur, run_id, case["id"], outcome, results["judge"], worker_id=None, attempts=None,
                                completed_at=None, counts=counts)
            if gate_passed is not None:
                self._gate(cur, run_id, gate_passed, baseline_ref, gate_failures or [], gate_metrics, counts)
        return counts

    def apply_messages(self, messages: list[tuple[str, dict[str, Any]]]) -> SaveCounts:
        """Write decoded trial.completed and run.completed payloads from Kafka in one transaction."""
        counts = SaveCounts()
        with self._write() as conn, conn.cursor() as cur:
            for msg_type, p in messages:
                if msg_type == TRIAL_COMPLETED:
                    cur.execute(PLACEHOLDER_RUN_SQL, (p["run_id"], p.get("suite"), p.get("target")))
                    self._trial(cur, p["run_id"], p["case_id"], p["outcome"], p["judge"], worker_id=p["worker_id"],
                                attempts=p["attempts"], completed_at=p.get("completed_at"), counts=counts)
                elif msg_type == RUN_COMPLETED:
                    self._apply_run_completed(cur, p, counts)
        return counts

    def _apply_run_completed(self, cur: psycopg.Cursor, p: dict[str, Any], counts: SaveCounts) -> None:
        s = p["summary"]
        run = {
            "run_id": p["run_id"], "suite": p["suite"], "target": p["target"], "transport": p["transport"],
            "agent_llm": p["agent_llm"], "judge": p["judge"], "trials_per_case": p["trials"], "seed": p["seed"],
            "git_sha": p["git_sha"], "branch": p.get("branch"), "trials_total": s["trials"],
            "trials_passed": s["trials_passed"], "pass_rate": s["pass_rate"],
            "mean_judge_score": s["mean_judge_score"], "judge_errors": s["judge_errors"],
            "trial_errors": s["trial_errors"], "summary": _json(s),
            "distributed": _json(p["distributed"]) if p.get("distributed") else None,
            "completed_at": _ts(p["completed_at"]),
        }
        if not self._complete_run(cur, run, counts):
            return  # redelivered run.completed: the run, its cases and its verdict are already stored
        for position, case in enumerate(p.get("cases", [])):
            self._case_result(cur, p["run_id"], position, case, counts)
        for lost in p.get("error_trials") or []:
            # The run was reported and gated without this trial. A result that a worker finished after the
            # coordinator stopped waiting must not contradict the case result, whichever arrives first.
            trial_id = f"{p['run_id']}:{lost['case_id']}:{lost['outcome']['trial']}"
            cur.execute("DELETE FROM trials WHERE trial_id = %s", (trial_id,))
            self._trial(cur, p["run_id"], lost["case_id"], lost["outcome"], p["judge"], worker_id=None,
                        attempts=None, completed_at=p["completed_at"], counts=counts)
        g = p["gate"]
        if g["evaluated"]:
            self._gate(cur, p["run_id"], bool(g["passed"]), g["baseline"], g["failures"], g.get("metrics"), counts)

    @contextmanager
    def _write(self) -> Iterator[psycopg.Connection]:
        """A pooled connection with one transaction: commit on success, roll back on any error."""
        with self.pool.connection() as conn, conn.transaction():
            yield conn

    @staticmethod
    def _complete_run(cur: psycopg.Cursor, run: dict[str, Any], counts: SaveCounts) -> bool:
        cur.execute(COMPLETE_RUN_SQL, run)
        if cur.fetchone() is None:
            counts.runs_already_completed += 1
            return False
        counts.runs_completed += 1
        return True

    @staticmethod
    def _case_result(cur: psycopg.Cursor, run_id: str, position: int, case: dict[str, Any],
                     counts: SaveCounts) -> None:
        cur.execute(CASE_RESULT_SQL, {
            "run_id": run_id, "id": case["id"], "position": position, "critical": case["critical"],
            "tags": list(case.get("tags") or []),
            "trials": case["trials"], "passed": case["passed"], "pass_rate": case["pass_rate"],
            "status": case["status"], "mean_judge_score": case.get("mean_judge_score"),
            "judge_errors": case.get("judge_errors", 0), "failures": _json(case.get("failures", [])),
        })
        counts.case_results += cur.rowcount

    @staticmethod
    def _trial(cur: psycopg.Cursor, run_id: str, case_id: str, outcome: dict[str, Any], judge_label: str, *,
               worker_id: str | None, attempts: int | None, completed_at: str | None, counts: SaveCounts) -> None:
        trial_id = f"{run_id}:{case_id}:{outcome['trial']}"
        trace = outcome["trace"]
        cur.execute(TRIAL_SQL, {
            "trial_id": trial_id, "run_id": run_id, "case_id": case_id, "trial": outcome["trial"],
            "seed": outcome["seed"], "passed": outcome["passed"], "failures": _json(outcome["failures"]),
            "checks": _json(outcome["checks"]), "trace": _json(trace), "latency_ms": trace.get("latency_ms"),
            "total_tokens": trace.get("total_tokens"), "worker_id": worker_id, "attempts": attempts,
            "completed_at": _ts(completed_at),
        })
        if cur.fetchone() is None:
            counts.trials_duplicate += 1
            return
        counts.trials_inserted += 1
        j = outcome.get("judge")
        if j:
            cur.execute(JUDGE_SQL, (trial_id, judge_label, j["score"], storable(j.get("reason") or ""),
                                    storable(j.get("error")),
                                    j.get("attempts") or 1, j.get("cache")))
            counts.judge_scores += cur.rowcount

    @staticmethod
    def _gate(cur: psycopg.Cursor, run_id: str, passed: bool, baseline_ref: str | None, failures: list[str],
              metrics: list[dict[str, Any]] | None, counts: SaveCounts) -> None:
        cur.execute(GATE_SQL, (run_id, passed, baseline_ref, _json(failures),
                               _json(metrics) if metrics is not None else None))
        counts.gate_verdicts += 1 if cur.fetchone() is not None else 0

    # ---- reads ----
    def _query(self, query: str, params: Any = None) -> list[dict[str, Any]]:
        try:
            with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, params)
                return cur.fetchall()
        except psycopg.errors.UndefinedTable as exc:
            raise StoreError(f"the results store is not set up in schema {self.schema}: "
                             "run `python -m evalh migrate` first") from exc

    def latest_passing_baseline(self, suite: str, branch: str = "main",
                                target: str | None = None) -> tuple[dict[str, Any], str] | None:
        """The latest completed run of a suite on a branch whose gate passed, shaped like a baseline file.

        A run of the same target comes first; without one it is the latest of any target, and the gate notes
        the difference. A run with trials that measured nothing is no baseline, although versions before the
        gate refused them stored some as passed (and did not count an unreachable agent in trial_errors)."""
        rows = self._query("""
            SELECT r.run_id, r.suite, r.target, r.agent_llm, r.judge, r.trials_per_case, r.seed, r.git_sha,
                   r.trials_total, r.trials_passed, r.pass_rate::float8 AS pass_rate,
                   r.mean_judge_score::float8 AS mean_judge_score, r.judge_errors, r.trial_errors, r.completed_at
            FROM runs r
            JOIN gate_verdicts g ON g.run_id = r.run_id AND g.passed
            WHERE r.suite = %s AND r.branch = %s AND r.status = 'completed'
              AND COALESCE(r.trial_errors, 0) = 0 AND COALESCE(r.judge_errors, 0) = 0
              AND EXISTS (SELECT 1 FROM case_results c WHERE c.run_id = r.run_id)
              AND NOT EXISTS (SELECT 1 FROM case_results c, jsonb_array_elements_text(c.failures) f
                              WHERE c.run_id = r.run_id AND f LIKE ANY (ARRAY['error: %%', 'target error: %%']))
            ORDER BY (r.target = %s) DESC, r.completed_at DESC, r.run_id DESC
            LIMIT 1""", (suite, branch, target or ""))
        if not rows:
            return None
        r = rows[0]
        cases = self._query("""
            SELECT case_id AS id, tags, critical, trials, passed, pass_rate::float8 AS pass_rate, status,
                   mean_judge_score::float8 AS mean_judge_score
            FROM case_results WHERE run_id = %s ORDER BY position""", (r["run_id"],))
        baseline = {
            "suite": r["suite"], "target": r["target"], "agent_llm": r["agent_llm"] or "", "judge": r["judge"],
            "trials": r["trials_per_case"], "seed": r["seed"],
            "summary": {"cases": len(cases), "trials": r["trials_total"], "trials_passed": r["trials_passed"],
                        "pass_rate": r["pass_rate"], "mean_judge_score": r["mean_judge_score"],
                        "judge_errors": r["judge_errors"], "trial_errors": r["trial_errors"] or 0},
            "cases": cases,
        }
        sha = (r["git_sha"] or "no sha")[:8]
        of = "" if target in (None, r["target"]) else f" of target {r['target']}"
        ref = f"postgres: latest passing run on {branch}{of} ({r['run_id']}, {sha}, {_iso(r['completed_at'])[:19]})"
        return baseline, ref

    def run_history(self, suite: str) -> list[dict[str, Any]]:
        """Completed runs of a suite, oldest first, shaped like run.completed for the trend printer."""
        rows = self._query("""
            SELECT r.run_id, r.target, r.git_sha, r.branch, r.completed_at, r.pass_rate::float8 AS pass_rate,
                   r.mean_judge_score::float8 AS mean_judge_score, r.trial_errors, g.passed AS gate_passed,
                   g.run_id IS NOT NULL AS gate_evaluated
            FROM runs r LEFT JOIN gate_verdicts g ON g.run_id = r.run_id
            WHERE r.suite = %s AND r.status = 'completed'
            ORDER BY r.completed_at, r.run_id""", (suite,))
        return [{"run_id": r["run_id"], "target": r["target"], "git_sha": r["git_sha"], "branch": r["branch"],
                 "completed_at": _iso(r["completed_at"]),
                 "summary": {"pass_rate": r["pass_rate"], "mean_judge_score": r["mean_judge_score"],
                             "trial_errors": r["trial_errors"] or 0},
                 "gate": {"evaluated": r["gate_evaluated"], "passed": r["gate_passed"]}} for r in rows]

    def case_trend(self, suite: str, last: int = 5) -> list[dict[str, Any]]:
        """The case_pass_rate_trend view for the last N runs of a suite, oldest first per case."""
        return self._query("""
            SELECT case_id, critical, run_id, git_sha, pass_rate::float8 AS pass_rate,
                   change::float8 AS change, rolling_pass_rate_5::float8 AS rolling_pass_rate_5, runs_ago
            FROM case_pass_rate_trend
            WHERE suite = %s AND runs_ago <= %s
            ORDER BY position, case_id, completed_at, run_id""", (suite, max(1, last)))

    def run_counts(self, run_id: str) -> dict[str, Any]:
        rows = self._query("""
            SELECT r.status,
                   (SELECT count(*) FROM case_results c WHERE c.run_id = r.run_id) AS case_results,
                   (SELECT count(*) FROM trials t WHERE t.run_id = r.run_id) AS trials,
                   (SELECT count(*) FROM judge_scores j JOIN trials t ON t.trial_id = j.trial_id
                     WHERE t.run_id = r.run_id) AS judge_scores,
                   (SELECT count(*) FROM judge_scores j JOIN trials t ON t.trial_id = j.trial_id
                     WHERE t.run_id = r.run_id AND j.cache = 'hit') AS judge_cache_hits,
                   (SELECT passed FROM gate_verdicts g WHERE g.run_id = r.run_id) AS gate_passed
            FROM runs r WHERE r.run_id = %s""", (run_id,))
        return rows[0] if rows else {}


    # ---- reads for the HTTP API (evalh serve) ----
    RUN_SELECT = """
        SELECT r.run_id, r.suite, r.target, r.transport, r.agent_llm, r.judge, r.trials_per_case, r.seed, r.git_sha,
               r.branch, r.completed_at, r.trials_total, r.trials_passed, r.pass_rate::float8 AS pass_rate,
               r.mean_judge_score::float8 AS mean_judge_score, r.judge_errors, r.trial_errors, r.summary,
               g.run_id IS NOT NULL AS gate_evaluated, g.passed AS gate_passed, g.baseline_ref, g.failures AS gate_failures,
               g.metrics AS gate_metrics
        FROM runs r LEFT JOIN gate_verdicts g ON g.run_id = r.run_id
        WHERE r.status = 'completed'"""

    def list_runs(self, suite: str | None = None, target: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        """Completed runs, newest first, optionally of one suite and one target."""
        rows = self._query(self.RUN_SELECT + """
              AND (%(suite)s::text IS NULL OR r.suite = %(suite)s)
              AND (%(target)s::text IS NULL OR r.target = %(target)s)
            ORDER BY r.completed_at DESC, r.run_id DESC
            LIMIT %(limit)s""", {"suite": suite, "target": target, "limit": max(1, limit)})
        return [_run_row(r) for r in rows]

    def count_runs(self) -> dict[str, int]:
        """Completed runs per suite, of the whole history."""
        return {r["suite"]: r["runs"] for r in self._query(
            "SELECT suite, count(*) AS runs FROM runs WHERE status = 'completed' GROUP BY suite ORDER BY suite")}

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        """One completed run with its case results in suite order, or None."""
        rows = self._query(self.RUN_SELECT + " AND r.run_id = %s", (run_id,))
        if not rows:
            return None
        run = _run_row(rows[0])
        run["cases"] = self._query("""
            SELECT case_id AS id, tags, critical, trials, passed, pass_rate::float8 AS pass_rate, status,
                   mean_judge_score::float8 AS mean_judge_score, judge_errors, failures
            FROM case_results WHERE run_id = %s ORDER BY position""", (run_id,))
        return run

    def case_trials(self, run_id: str, case_id: str) -> list[dict[str, Any]]:
        """The trials of one case of a run with their checks, judge verdict and trace, in trial order."""
        rows = self._query("""
            SELECT t.trial, t.seed, t.passed, t.failures, t.checks, t.trace, t.worker_id, t.attempts,
                   j.score, j.reason, j.error, j.attempts AS judge_attempts, j.cache, j.trial_id IS NOT NULL AS judged
            FROM trials t LEFT JOIN judge_scores j ON j.trial_id = t.trial_id
            WHERE t.run_id = %s AND t.case_id = %s
            ORDER BY t.trial""", (run_id, case_id))
        return [{"trial": r["trial"], "seed": r["seed"], "passed": r["passed"], "failures": r["failures"],
                 "checks": r["checks"], "trace": r["trace"], "worker_id": r["worker_id"], "attempts": r["attempts"],
                 "judge": ({"score": r["score"], "reason": r["reason"], "error": r["error"],
                            "attempts": r["judge_attempts"], "cache": r["cache"]} if r["judged"] else None)}
                for r in rows]

    def case_history(self, suite: str, target: str | None = None, last: int = 10) -> list[dict[str, Any]]:
        """Each case's pass rate in the last N completed runs of a suite (optionally one target), oldest first."""
        return [dict(r, completed_at=_iso(r["completed_at"])) for r in self._query("""
            WITH recent AS (
                SELECT run_id, target, completed_at FROM runs
                WHERE status = 'completed' AND suite = %(suite)s
                  AND (%(target)s::text IS NULL OR target = %(target)s)
                ORDER BY completed_at DESC, run_id DESC LIMIT %(last)s)
            SELECT c.case_id, c.critical, c.position, r.run_id, r.target, r.completed_at,
                   c.pass_rate::float8 AS pass_rate, c.status
            FROM recent r JOIN case_results c ON c.run_id = r.run_id
            ORDER BY c.position, c.case_id, r.completed_at, r.run_id""",
            {"suite": suite, "target": target, "last": max(1, last)})]


def _run_row(r: dict[str, Any]) -> dict[str, Any]:
    """A runs row (joined with its gate verdict) in the API's run shape."""
    summary = dict(r["summary"] or {})
    summary.update(trials=r["trials_total"], trials_passed=r["trials_passed"], pass_rate=r["pass_rate"],
                   mean_judge_score=r["mean_judge_score"], judge_errors=r["judge_errors"],
                   trial_errors=r["trial_errors"] or 0)
    return {"run_id": r["run_id"], "suite": r["suite"], "target": r["target"], "transport": r["transport"],
            "agent_llm": r["agent_llm"], "judge": r["judge"], "trials_per_case": r["trials_per_case"],
            "seed": r["seed"], "git_sha": r["git_sha"], "branch": r["branch"],
            "completed_at": _iso(r["completed_at"]), "summary": summary,
            "gate": {"evaluated": r["gate_evaluated"], "passed": r["gate_passed"], "baseline_ref": r["baseline_ref"],
                     "failures": r["gate_failures"] or [], "metrics": r["gate_metrics"] or []}}
