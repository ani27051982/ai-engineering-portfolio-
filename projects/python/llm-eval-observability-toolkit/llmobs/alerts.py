# Alert engine: evaluates every rule of config/alert_rules.yaml at a time T (wall clock in the
# service, the simulated clock in the demo) and runs the per-rule state machine
#   inactive -> pending -> firing -> resolved   (pending -> inactive when the breach clears early)
# Transitions to firing and resolved are stored with their alert.v1 event in one transaction
# (transactional outbox), and only if the stored state is still the one this engine read (compare and
# set), so replicas publish each transition once and a failed write is tried again a minute later.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from jsonschema import Draft202012Validator

from llmobs.collector import ALERTS_TOPIC
from llmobs.config import AlertConfig, AlertRule
from llmobs.metrics import Metrics
from llmobs.store.base import AlertRow, OutboxEvent, Store
from llmobs.util import dt_to_ns, iso, percentile, round_half_up, sha_hex

log = logging.getLogger("llmobs.alerts")

_NS = 1_000_000_000


@dataclass(frozen=True)
class Measurement:
    value: float | None  # None: not enough data
    breached: bool


def alert_id(rule: str, started_at: datetime) -> str:
    return sha_hex(f"{rule}|{iso(started_at)}")[:32]


class AlertEngine:
    def __init__(
        self, cfg: AlertConfig, store: Store, metrics: Metrics, message_schema: dict[str, Any] | None = None
    ) -> None:
        self.cfg = cfg
        self.store = store
        self.metrics = metrics
        self._message = Draft202012Validator(message_schema) if message_schema else None
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.after_evaluate: list[Callable[[], None]] = []

    # ------------------------------------------------------------ measurements

    def measure(self, rule: AlertRule, at: datetime) -> Measurement:
        t = dt_to_ns(at)
        window = (rule.window_s or 0) * _NS
        if rule.type == "latency_p95":
            points = self.store.llm_points(t - window, t, rule.app, rule.route, rule.model)
            if len(points) < rule.min_count:
                return Measurement(None, False)
            p95 = percentile(sorted(p.duration_ms for p in points), 95)
            value = round_half_up(p95, 3)  # type: ignore[arg-type]
            return Measurement(value, value > rule.threshold)
        if rule.type == "error_rate":
            points = self.store.llm_points(t - window, t, rule.app, rule.route, rule.model)
            if len(points) < rule.min_count:
                return Measurement(None, False)
            rate = sum(1 for p in points if p.status == "ERROR") / len(points)
            return Measurement(round_half_up(rate, 4), rate > rule.threshold)
        if rule.type == "daily_cost":
            day_start = at.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
            total = self.store.cost_sum(dt_to_ns(day_start), t, rule.app, rule.route, rule.model)
            value = round_half_up(total, 8)
            return Measurement(value, value > rule.threshold)
        if rule.type == "eval_pass_rate_drop":
            base_window = (rule.baseline_window_s or 0) * _NS
            now_rows = self.store.evals(t - window, t, rule.evaluator, rule.app, rule.route, rule.model)
            base_rows = self.store.evals(t - window - base_window, t - window, rule.evaluator, rule.app, rule.route, rule.model)
            if len(now_rows) < rule.min_count or len(base_rows) < rule.min_count:
                return Measurement(None, False)
            drop = (sum(r.passed for r in base_rows) / len(base_rows)) - (sum(r.passed for r in now_rows) / len(now_rows))
            return Measurement(round_half_up(drop, 4), drop > rule.threshold)
        if rule.type == "pii_leak_count":
            rows = self.store.evals(t - window, t, "pii_leak", rule.app, rule.route, rule.model)
            count = sum(1 for r in rows if not r.passed)
            return Measurement(float(count), count > rule.threshold)
        raise ValueError(f"unknown rule type {rule.type}")

    # ------------------------------------------------------------ state machine

    def evaluate(self, at: datetime | None = None) -> dict[str, Any]:
        at = (at or datetime.now(UTC)).astimezone(UTC)
        transitions: list[dict[str, Any]] = []
        with self._lock:
            for rule in self.cfg.rules:
                try:
                    transition = self._evaluate_rule(rule, at)
                except Exception:
                    log.exception("alert rule evaluation failed", extra={"rule": rule.name})
                    continue
                if transition:
                    transitions.append(transition)
            self._set_gauges()
        for hook in self.after_evaluate:
            try:
                hook()
            except Exception as exc:  # the transitions are stored; the relay's next pass publishes them
                log.warning("work after the alert evaluation failed, it is tried again later", extra={"error": str(exc)})
        return {"evaluated_at": iso(at), "transitions": transitions}

    def _set_gauges(self) -> None:
        """From the stored state after every evaluation, because another replica may have made the
        transition (and after a restart no transition happens while an alert keeps firing)."""
        try:
            firing = self.store.firing_rules()
        except Exception as exc:
            log.warning("alert gauges not updated", extra={"error": str(exc)})
            return
        for rule in self.cfg.rules:
            self.metrics.alerts_firing.labels(rule=rule.name).set(1 if rule.name in firing else 0)

    def _evaluate_rule(self, rule: AlertRule, at: datetime) -> dict[str, Any] | None:
        # Read before the measurement: a transition another engine makes meanwhile then fails the compare
        # and set, instead of an old measurement opening a second alert after that engine resolved the first.
        current = self.store.open_alert(rule.name)
        m = self.measure(rule, at)
        if m.breached:
            if current is None:
                state = "firing" if rule.for_s == 0 else "pending"
                row = AlertRow(
                    alert_id(rule.name, at),
                    rule.name,
                    rule.type,
                    rule.name,
                    rule.severity,
                    state,
                    m.value,
                    rule.threshold,
                    rule.labels,
                    at,
                    at if state == "firing" else None,
                    None,
                    at,
                    rule.summary,
                )
                return self._transition(rule, row, None, m.value)
            if current.state == "pending" and at - current.started_at >= timedelta(seconds=rule.for_s):
                firing = replace(current, state="firing", fired_at=at, value=m.value, last_evaluated_at=at)
                return self._transition(rule, firing, "pending", m.value)
            self.store.touch_alert(current.alert_id, current.state, m.value, at)
            return None
        if current is None:
            return None
        if current.state == "pending":
            if not self.store.delete_alert(current.alert_id):
                return None  # another engine changed it since it was read
            log.info("alert cleared before firing", extra={"rule": rule.name, "alert_id": current.alert_id})
            return {"rule": rule.name, "from": "pending", "to": "inactive", "value": m.value}
        resolved = replace(current, state="resolved", resolved_at=at, value=m.value, last_evaluated_at=at)
        return self._transition(rule, resolved, "firing", m.value)

    def _transition(self, rule: AlertRule, row: AlertRow, expected: str | None, value: float | None) -> dict[str, Any] | None:
        """Store the new state if the stored one is still `expected` (None: no open alert)."""
        previous = expected or "inactive"
        events: list[OutboxEvent] = []
        if row.state in ("firing", "resolved"):
            message = alert_message(row)
            if self._message is not None:
                self._message.validate(message)
            events.append(
                OutboxEvent(ALERTS_TOPIC, row.fingerprint, message, {"schema-version": "1", "correlation-id": row.alert_id})
            )
        if not self.store.transition_alert(row, expected, events):
            log.info(
                "transition already made by another engine",
                extra={"rule": rule.name, "alert_id": row.alert_id, "state": row.state},
            )
            return None
        level = logging.WARNING if row.state == "firing" else logging.INFO
        log.log(
            level,
            "alert transition",
            extra={
                "rule": rule.name,
                "from": previous,
                "to": row.state,
                "value": value,
                "alert_id": row.alert_id,
                "at": iso(row.last_evaluated_at),
            },
        )
        return {"rule": rule.name, "from": previous, "to": row.state, "value": value}

    # ------------------------------------------------------------ schedule

    def start(self) -> None:
        def loop() -> None:
            while not self._stop.wait(self.cfg.evaluation_interval_s):
                try:
                    self.evaluate()
                except Exception:
                    log.exception("scheduled alert evaluation failed")

        self._thread = threading.Thread(target=loop, name="llmobs-alerts", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)


def alert_dict(row: AlertRow) -> dict[str, Any]:
    return {
        "alert_id": row.alert_id,
        "rule": row.rule,
        "type": row.type,
        "fingerprint": row.fingerprint,
        "severity": row.severity,
        "state": row.state,
        "value": row.value,
        "threshold": row.threshold,
        "labels": row.labels,
        "started_at": iso(row.started_at),
        "fired_at": iso(row.fired_at),
        "resolved_at": iso(row.resolved_at),
        "last_evaluated_at": iso(row.last_evaluated_at),
        "summary": row.summary,
    }


def alert_message(row: AlertRow) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "alert_id": row.alert_id,
        "rule": row.rule,
        "type": row.type,
        "fingerprint": row.fingerprint,
        "state": row.state,
        "severity": row.severity,
        "value": row.value,
        "threshold": row.threshold,
        "labels": row.labels,
        "started_at": iso(row.started_at),
        "fired_at": iso(row.fired_at),
        "resolved_at": iso(row.resolved_at),
        "event_at": iso(row.last_evaluated_at),
        "summary": row.summary,
    }
