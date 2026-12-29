# Author: Animesh Kumar Dubey

"""Serving service: router state, model cache, prediction log and lifecycle actions.

Where state lives depends on configuration (see README "Data stores"):

* router state: ``LocalRouterStore`` (memory plus file, one process) or
  ``RedisRouterStore`` (shared by every replica, pub/sub invalidation, release lock);
* prediction log: in memory, or the Postgres ``prediction_log`` table, fed through Kafka
  (``prediction.logged`` events and the ``app.log_consumer`` group) or, without Kafka,
  by a background ``DirectWriter``;
* release events: ``model.promoted`` and ``model.rolled_back`` on Kafka when it is on.
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from typing import Any

import numpy as np

from .comparison import PredictionLog, PredictionRecord, build_report, rounded
from .config import Settings
from .gates import evaluate_gates
from .metrics import Metrics
from .mirror import MirrorPool
from .outage import is_outage
from .registry import ModelRegistry, RegistryError
from .router_store import (
    LocalRouterStore,
    ReleaseLockBusy,
    RouterStore,
    RouterStoreUnavailable,
    new_window_id,
)
from .routing import Mode, RouterState, choose_route

logger = logging.getLogger(__name__)

MIRROR_WAIT_S = 1.0  # a report waits this long for copies this replica has queued


class ServiceError(Exception):
    def __init__(self, status_code: int, detail: Any) -> None:
        super().__init__(str(detail))
        self.status_code = status_code
        self.detail = detail


class ServingService:
    def __init__(
        self,
        settings: Settings,
        registry: ModelRegistry,
        *,
        router_store: RouterStore | None = None,
        pg_log: Any = None,
        writer: Any = None,
        events: Any = None,
    ) -> None:
        self.settings = settings
        self.registry = registry
        self.log = PredictionLog(settings.log_capacity)
        self.metrics = Metrics()
        self._models: dict[str, Any] = {}
        self._model_lock = threading.Lock()  # not _lock: a request must not wait for an admin
        self._lock = threading.RLock()
        self.mirrors = MirrorPool()
        self.store: RouterStore = router_store or LocalRouterStore(
            settings.resolved_state_file, registry
        )
        self.pg_log = pg_log  # PostgresPredictionLog: report computed in SQL
        self.writer = writer  # DirectWriter: Postgres log without Kafka
        self.events = events  # EventPublisher: Kafka
        self._refresh_gauges(self.state)

    @property
    def state(self) -> RouterState:
        """Current router state (from memory, or Redis through the local cache)."""
        return self.store.get()

    @property
    def log_backend(self) -> str:
        return "postgres" if self.pg_log is not None else "memory"

    # ---- model cache ----------------------------------------------------------
    def _model(self, version: str) -> Any:
        model = self._models.get(version)
        if model is None:
            with self._model_lock:
                model = self._models.get(version)
                if model is None:
                    model = self.registry.load(version)
                    self._models[version] = model
        return model

    def warm_up(self) -> None:
        state = self.state
        for version in (state.production_version, state.candidate_version):
            if version:
                self._model(version)

    def expected_features(self, version: str | None = None) -> int | None:
        version = version or self.state.production_version
        if not version:
            return None
        return getattr(self._model(version), "n_features_in_", None)

    def on_router_change(self, state: RouterState) -> None:
        """Called by the Redis store when another replica changed the router."""
        self._refresh_gauges(state)
        self.metrics.inc("gateway_router_invalidations_total")

    def _refresh_gauges(self, state: RouterState) -> None:
        for mode in Mode:
            self.metrics.set("gateway_router_mode", 1 if state.mode is mode else 0, mode=mode.value)
        self.metrics.set("gateway_canary_percent", state.canary_percent)

    # ---- prediction -----------------------------------------------------------
    def _score(self, version: str, features: Sequence[float]) -> tuple[int, float, float]:
        model = self._model(version)
        x = np.asarray(features, dtype=float).reshape(1, -1)
        start = time.perf_counter()
        proba = np.asarray(model.predict_proba(x)[0], dtype=float)
        latency_ms = (time.perf_counter() - start) * 1000
        # NaN would pass every comparison unseen, and the prediction log refuses it.
        if not np.all((proba >= 0) & (proba <= 1 + 1e-9)):
            raise ValueError(f"{version} returned values that are no probabilities")
        classes = list(getattr(model, "classes_", range(len(proba))))
        positive_idx = classes.index(1) if 1 in classes else len(proba) - 1
        prediction = int(classes[int(np.argmax(proba))])
        return prediction, min(1.0, float(proba[positive_idx])), latency_ms

    def _record(self, call_id, caller_id, version, role, route, window_id, result=None,
                error=None, latency=0.0):
        prediction, probability = (result[0], result[1]) if result else (None, None)
        record = PredictionRecord(
            request_id=call_id,
            caller_id=caller_id,
            version=version,
            role=role,
            route=route,
            prediction=prediction,
            probability=probability,
            latency_ms=round(latency, 4),
            error=error,
            window_id=window_id,
            model_name=self.settings.model_name,
            replica=self.settings.replica_id,
        )
        if self.pg_log is None:
            self.log.add(record)
        if self.writer is not None:
            self.writer.add(record)
        if self.events is not None:
            self.events.prediction(record)

    def predict(self, features: Sequence[float], caller_id: str) -> dict[str, Any]:
        """Score a request. A shadow or mirror copy is only queued here."""
        state = self.state
        if state.production_version is None:
            raise ServiceError(503, "no production model is registered; run training first")

        expected = self.expected_features(state.production_version)
        if expected is not None and len(features) != expected:
            raise ServiceError(422, f"expected {expected} features, got {len(features)}")

        # The caller's id only picks the bucket. The call gets an id of its own, shared by the
        # versions that score it, so a caller who comes back is counted every time.
        call_id = uuid.uuid4().hex
        decision = choose_route(state, caller_id, self.settings.canary_mirror)
        route = decision.route.value
        window = state.window_id
        start = time.perf_counter()
        try:
            prediction, probability, latency = self._score(decision.serve_version, features)
        except Exception as exc:
            latency = (time.perf_counter() - start) * 1000
            self._record(call_id, caller_id, decision.serve_version, "served", route, window,
                         error=repr(exc), latency=latency)
            self.metrics.inc("gateway_prediction_errors_total", version=decision.serve_version, role="served")
            raise ServiceError(500, f"model {decision.serve_version} failed to score request") from exc

        self._record(call_id, caller_id, decision.serve_version, "served", route, window,
                     (prediction, probability), latency=latency)
        self.metrics.inc("gateway_requests_total", version=decision.serve_version, route=route)

        mirror_version = decision.mirror_version
        if mirror_version and not self.mirrors.submit(
                lambda: self._mirror(mirror_version, list(features), call_id, caller_id, route,
                                     window)):
            self.metrics.inc("gateway_mirror_dropped_total", version=mirror_version)
            if self.mirrors.stuck():
                # Evidence: a candidate that hangs must not pass the error gate on the copies
                # that it answered before.
                self._record(call_id, caller_id, mirror_version, "mirror", route, window,
                             error="not scored: the threads for copies hang")

        return {
            "prediction": prediction,
            "probability": round(probability, 6),
            "model_version": decision.serve_version,
            "route": route,
            "request_id": caller_id,
        }

    def _mirror(self, version: str, features: list[float], call_id: str, caller_id: str,
                route: str, window_id: str) -> None:
        """Score a copy of the request. Never raises and never touches the response."""
        start = time.perf_counter()
        try:
            prediction, probability, latency = self._score(version, features)
        except Exception as exc:  # a broken candidate must not affect callers
            latency = (time.perf_counter() - start) * 1000
            self._record(call_id, caller_id, version, "mirror", route, window_id,
                         error=repr(exc), latency=latency)
            self.metrics.inc("gateway_prediction_errors_total", version=version, role="mirror")
            logger.warning("mirror scoring failed for %s: %r", version, exc)
            return
        self._record(call_id, caller_id, version, "mirror", route, window_id,
                     (prediction, probability), latency=latency)
        self.metrics.inc("gateway_mirror_predictions_total", version=version)

    # ---- admin ----------------------------------------------------------------
    @contextlib.contextmanager
    def _exclusive(self) -> Iterator[None]:
        """Serialise router changes, promotions and rollbacks: in this process with a
        lock, and across replicas with the store's release lock (Redis)."""
        try:
            with self._lock, self.store.release_lock():
                yield
        except ReleaseLockBusy as exc:
            self.metrics.inc("gateway_release_lock_busy_total")
            raise ServiceError(409, str(exc)) from exc
        except RouterStoreUnavailable as exc:
            raise ServiceError(503, str(exc)) from exc
        except Exception as exc:
            if is_outage(exc):
                raise ServiceError(503, f"the registry is not available: {exc}") from exc
            raise

    def _put(self, state: RouterState) -> None:
        self.store.renew_lock()  # loading a model may have taken long: still the holder?
        self.store.put(state)
        self._refresh_gauges(state)

    def configure_router(
        self,
        candidate_version: str | None = None,
        mode: str | None = None,
        canary_percent: float | None = None,
        clear_candidate: bool = False,
    ) -> dict[str, Any]:
        with self._exclusive():
            current = self.store.read_locked()
            new = RouterState(**vars(current))
            if clear_candidate:
                new.candidate_version = None
                new.mode = Mode.OFF
            if candidate_version is not None:
                try:
                    self.registry.get_version(candidate_version)
                except RegistryError as exc:
                    raise ServiceError(404, str(exc)) from exc
                if candidate_version == new.production_version:
                    raise ServiceError(409, "candidate must differ from the production version")
                new.candidate_version = candidate_version
                if candidate_version != current.candidate_version:
                    # Nothing is known about it yet: it does not inherit the old one's share.
                    new.mode, new.canary_percent = Mode.OFF, 0.0
            if mode is not None:
                new.mode = Mode(mode)
            if canary_percent is not None:
                if not 0 <= canary_percent <= 100:
                    raise ServiceError(422, "canary_percent must be between 0 and 100")
                new.canary_percent = float(canary_percent)
            if new.mode is not Mode.OFF and new.candidate_version is None:
                raise ServiceError(409, f"mode '{new.mode.value}' needs a candidate_version")

            if new.candidate_version and (new.mode is not Mode.OFF
                                          or new.candidate_version != current.candidate_version):
                self._check_candidate(new)  # but a bad candidate can always be switched off
            if new.candidate_version != current.candidate_version:
                new.window_id = new_window_id()  # a new candidate starts a new comparison
                self.log.clear()
            self._put(new)
            return new.to_dict()

    def _load_for_admin(self, version: str) -> Any:
        """Load a version before anything changes, or refuse the action."""
        try:
            return self._model(version)
        except Exception as exc:
            if is_outage(exc):
                raise
            raise ServiceError(409, f"{version} cannot be loaded, nothing was changed: "
                                    f"{exc!r}") from exc

    def _check_candidate(self, new: RouterState) -> None:
        """Refuse a candidate that cannot load or that reads other inputs than production."""
        needs = getattr(self._load_for_admin(new.candidate_version), "n_features_in_", None)
        gets = self.expected_features(new.production_version) if new.production_version else None
        if None not in (needs, gets) and needs != gets:
            raise ServiceError(409, f"{new.candidate_version} needs {needs} features, production "
                                    f"{new.production_version} gets {gets}")

    def reset_comparison(self) -> dict[str, Any]:
        with self._exclusive():
            new = self.store.read_locked()
            new.window_id = new_window_id()
            self.log.clear()
            self._put(new)
            return {"cleared": True, "window_id": new.window_id}

    def compare(self) -> dict[str, Any]:
        """The report for people; the gates in it were evaluated on the exact values."""
        return rounded(self._report(self.state))

    def _report(self, state: RouterState) -> dict[str, Any]:
        self.mirrors.wait(MIRROR_WAIT_S)
        prod, cand = state.production_version, state.candidate_version
        if self.pg_log is not None:
            try:
                report = self.pg_log.report(self.settings.model_name, state.window_id, prod, cand)
            except Exception as exc:  # noqa: BLE001 - e.g. Postgres unreachable
                raise ServiceError(503, f"prediction log unavailable: {exc}") from exc
        else:
            records = [r for r in self.log.snapshot() if r.window_id == state.window_id]
            report = build_report(records, prod, cand)
        report["mode"] = state.mode.value
        report["canary_percent"] = state.canary_percent
        report["window_id"] = state.window_id
        report["log_backend"] = self.log_backend
        report["offline_metrics"] = {
            role: self._offline_metrics(version)
            for role, version in (("production", prod), ("candidate", cand))
            if version
        }
        report["promotion_gates"] = evaluate_gates(report, self.settings.gates)
        return report

    def _offline_metrics(self, version: str) -> dict[str, float]:
        try:
            return dict(self.registry.get_version(version).metrics)
        except RegistryError:
            return {}

    def _check_expected(self, state: RouterState, expected: str | None) -> None:
        """The admin may say which production version they saw. If it is another one now
        (somebody was faster, or the same call was sent twice), nothing is done."""
        if expected is not None and state.production_version != expected:
            raise ServiceError(409, f"production is {state.production_version}, not {expected}: "
                                    "nothing was changed")

    def _save_after_release(self, new: RouterState) -> None:
        """The production pointer has moved: a router store that fails now does not undo that.
        Every replica takes the production version from the registry within the cache time."""
        self.log.clear()
        try:
            self._put(new)
        except (ReleaseLockBusy, RouterStoreUnavailable) as exc:
            logger.warning("%s is production, but the router state was not saved: %s",
                           new.production_version, exc)

    def promote(self, expected_production: str | None = None) -> dict[str, Any]:
        with self._exclusive():
            state = self.store.read_locked()
            self._check_expected(state, expected_production)
            report = self._report(state)
            gates = report["promotion_gates"]
            if not gates["passed"]:
                self.metrics.inc("gateway_promotions_blocked_total")
                raise ServiceError(
                    409, {"message": "promotion blocked by gates", "promotion_gates": gates}
                )
            report = rounded(report)
            previous = state.production_version
            candidate = state.candidate_version
            cand_stats = report["versions"].get(candidate, {})
            evidence = {
                "paired_samples": report["paired_samples"],
                "agreement_rate": report["agreement_rate"],
                "mean_probability_delta": report["mean_probability_delta"],
                "candidate_error_rate": cand_stats.get("error_rate"),
            }
            details = ({"details": {"window_id": state.window_id, **evidence}}
                       if getattr(self.registry, "records_audit", False) else {})
            self.store.renew_lock()  # the report may have taken long: still the holder?
            try:
                self.registry.set_production(candidate, expected=previous, **details)
            except RegistryError as exc:
                raise ServiceError(409, str(exc)) from exc
            self.metrics.inc("gateway_promotions_total")
            if self.events is not None:
                self.events.promoted(previous, candidate, state.window_id, evidence)
            logger.info("promoted %s (previous production %s)", candidate, previous)
            new = RouterState(production_version=candidate, window_id=new_window_id())
            self._save_after_release(new)
            return {
                "promoted": candidate,
                "previous_production": previous,
                "promotion_gates": gates,
                "router": new.to_dict(),
            }

    def rollback(self, expected_production: str | None = None) -> dict[str, Any]:
        with self._exclusive():
            state = self.store.read_locked()
            self._check_expected(state, expected_production)
            current = state.production_version
            history = self.registry.production_history()
            if not history:
                raise ServiceError(409, "no earlier production version to roll back to")
            self._load_for_admin(history[-1])  # a damaged model must not become production
            self.store.renew_lock()
            try:
                restored = self.registry.rollback_production(expected=current)
            except RegistryError as exc:
                raise ServiceError(409, str(exc)) from exc
            self.metrics.inc("gateway_rollbacks_total")
            if self.events is not None:
                self.events.rolled_back(current, restored)
            logger.warning("rolled back production from %s to %s", current, restored)
            new = RouterState(production_version=restored, window_id=new_window_id())
            self._save_after_release(new)
            return {
                "rolled_back_from": current,
                "production_version": restored,
                "router": new.to_dict(),
            }

    def models(self) -> dict[str, Any]:
        body = {
            "production_version": self.registry.get_production(),
            "production_history": self.registry.production_history(),
            "versions": [v.to_dict() for v in self.registry.list_versions()],
        }
        if hasattr(self.registry, "audit_log"):
            body["release_audit"] = self.registry.audit_log()
        return body

    # ---- observability and shutdown -------------------------------------------
    def render_metrics(self) -> str:
        if self.events is not None:
            for outcome, value in self.events.stats().items():
                self.metrics.set("gateway_kafka_events", value, outcome=outcome)
        if self.writer is not None:
            for outcome, value in self.writer.stats().items():
                self.metrics.set("gateway_pg_log_writer", value, outcome=outcome)
        for name, value in self.store.stats().items():
            self.metrics.set("gateway_router_store", value, counter=name)
        return self.metrics.render()

    def close(self) -> None:
        """Graceful shutdown: finish the queued mirror copies, flush the Kafka producer and
        the Postgres writer, stop the Redis listener."""
        left = self.mirrors.close()
        if left:
            logger.warning("%d mirror copies were not scored before shutdown", left)
        if self.events is not None:
            left = self.events.close(5.0)
            if left:
                logger.warning("%d Kafka records were not delivered before shutdown", left)
        if self.writer is not None:
            self.writer.close()
        self.store.close()
