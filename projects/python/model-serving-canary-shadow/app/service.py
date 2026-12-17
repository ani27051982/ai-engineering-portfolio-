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
from collections.abc import Callable, Iterator, Sequence
from typing import Any

import numpy as np

from .comparison import PredictionLog, PredictionRecord, build_report
from .config import Settings
from .gates import evaluate_gates
from .metrics import Metrics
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
        self._lock = threading.RLock()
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
            with self._lock:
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
        proba = model.predict_proba(x)[0]
        latency_ms = (time.perf_counter() - start) * 1000
        classes = list(getattr(model, "classes_", range(len(proba))))
        positive_idx = classes.index(1) if 1 in classes else len(proba) - 1
        prediction = int(classes[int(np.argmax(proba))])
        return prediction, float(proba[positive_idx]), latency_ms

    def _record(self, request_id, version, role, route, window_id, result=None, error=None,
                latency=0.0):
        prediction, probability = (result[0], result[1]) if result else (None, None)
        record = PredictionRecord(
            request_id=request_id,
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

    def predict(
        self, features: Sequence[float], request_id: str
    ) -> tuple[dict[str, Any], Callable[[], None] | None]:
        """Score a request. Returns the response and an optional background mirror task."""
        state = self.state
        if state.production_version is None:
            raise ServiceError(503, "no production model is registered; run training first")

        expected = self.expected_features(state.production_version)
        if expected is not None and len(features) != expected:
            raise ServiceError(422, f"expected {expected} features, got {len(features)}")

        decision = choose_route(state, request_id, self.settings.canary_mirror)
        route = decision.route.value
        window = state.window_id
        start = time.perf_counter()
        try:
            prediction, probability, latency = self._score(decision.serve_version, features)
        except Exception as exc:
            latency = (time.perf_counter() - start) * 1000
            self._record(request_id, decision.serve_version, "served", route, window,
                         error=repr(exc), latency=latency)
            self.metrics.inc("gateway_prediction_errors_total", version=decision.serve_version, role="served")
            raise ServiceError(500, f"model {decision.serve_version} failed to score request") from exc

        self._record(request_id, decision.serve_version, "served", route, window,
                     (prediction, probability), latency=latency)
        self.metrics.inc("gateway_requests_total", version=decision.serve_version, route=route)

        response = {
            "prediction": prediction,
            "probability": round(probability, 6),
            "model_version": decision.serve_version,
            "route": route,
            "request_id": request_id,
        }

        mirror_task = None
        if decision.mirror_version:
            mirror_version = decision.mirror_version
            features_copy = list(features)

            def mirror_task() -> None:
                self._mirror(mirror_version, features_copy, request_id, route, window)

        return response, mirror_task

    def _mirror(self, version: str, features: list[float], request_id: str, route: str,
                window_id: str = "") -> None:
        """Score a copy of the request. Never raises and never touches the response."""
        start = time.perf_counter()
        try:
            prediction, probability, latency = self._score(version, features)
        except Exception as exc:  # a broken candidate must not affect callers
            latency = (time.perf_counter() - start) * 1000
            self._record(request_id, version, "mirror", route, window_id, error=repr(exc),
                         latency=latency)
            self.metrics.inc("gateway_prediction_errors_total", version=version, role="mirror")
            logger.warning("mirror scoring failed for %s: %r", version, exc)
            return
        self._record(request_id, version, "mirror", route, window_id, (prediction, probability),
                     latency=latency)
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

    def _put(self, state: RouterState) -> None:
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
            current = self.state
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
            if mode is not None:
                new.mode = Mode(mode)
            if canary_percent is not None:
                if not 0 <= canary_percent <= 100:
                    raise ServiceError(422, "canary_percent must be between 0 and 100")
                new.canary_percent = float(canary_percent)
            if new.mode is not Mode.OFF and new.candidate_version is None:
                raise ServiceError(409, f"mode '{new.mode.value}' needs a candidate_version")

            if new.candidate_version:
                self._model(new.candidate_version)  # fail fast if it cannot load
            if new.candidate_version != current.candidate_version:
                new.window_id = new_window_id()  # a new candidate starts a new comparison
                self.log.clear()
            self._put(new)
            return new.to_dict()

    def reset_comparison(self) -> dict[str, Any]:
        with self._exclusive():
            new = RouterState(**vars(self.state))
            new.window_id = new_window_id()
            self.log.clear()
            self._put(new)
            return {"cleared": True, "window_id": new.window_id}

    def compare(self, state: RouterState | None = None) -> dict[str, Any]:
        state = state or self.state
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

    def promote(self) -> dict[str, Any]:
        with self._exclusive():
            state = self.state
            report = self.compare(state)
            gates = report["promotion_gates"]
            if not gates["passed"]:
                self.metrics.inc("gateway_promotions_blocked_total")
                raise ServiceError(
                    409, {"message": "promotion blocked by gates", "promotion_gates": gates}
                )
            previous = state.production_version
            candidate = state.candidate_version
            cand_stats = report["versions"].get(candidate, {})
            evidence = {
                "paired_samples": report["paired_samples"],
                "agreement_rate": report["agreement_rate"],
                "mean_probability_delta": report["mean_probability_delta"],
                "candidate_error_rate": cand_stats.get("error_rate"),
            }
            if getattr(self.registry, "records_audit", False):
                self.registry.set_production(
                    candidate, details={"window_id": state.window_id, **evidence}
                )
            else:
                self.registry.set_production(candidate)
            new = RouterState(production_version=candidate, window_id=new_window_id())
            self.log.clear()
            self._put(new)
            self.metrics.inc("gateway_promotions_total")
            if self.events is not None:
                self.events.promoted(previous, candidate, state.window_id, evidence)
            logger.info("promoted %s (previous production %s)", candidate, previous)
            return {
                "promoted": candidate,
                "previous_production": previous,
                "promotion_gates": gates,
                "router": new.to_dict(),
            }

    def rollback(self) -> dict[str, Any]:
        with self._exclusive():
            current = self.state.production_version
            try:
                restored = self.registry.rollback_production()
            except RegistryError as exc:
                raise ServiceError(409, str(exc)) from exc
            self._model(restored)
            new = RouterState(production_version=restored, window_id=new_window_id())
            self.log.clear()
            self._put(new)
            self.metrics.inc("gateway_rollbacks_total")
            if self.events is not None:
                self.events.rolled_back(current, restored)
            logger.warning("rolled back production from %s to %s", current, restored)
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
        """Graceful shutdown: flush the Kafka producer and the Postgres writer, stop the
        Redis listener."""
        if self.events is not None:
            left = self.events.close(5.0)
            if left:
                logger.warning("%d Kafka records were not delivered before shutdown", left)
        if self.writer is not None:
            self.writer.close()
        self.store.close()
