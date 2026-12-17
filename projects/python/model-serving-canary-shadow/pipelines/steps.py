# Author: Animesh Kumar Dubey

"""Pipeline steps: train, register, start shadow.

Each step takes and returns plain JSON-serialisable dicts so the same functions run
from ``pipelines.run_pipeline`` (plain Python, used by ``make pipeline``) and from the
illustrative Airflow DAG in ``pipelines.retrain_dag`` (passed between tasks via XCom;
the staged artifact path assumes the tasks share a volume).
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import httpx
import joblib

from app.registry import build_registry
from app.training import fit_and_evaluate

logger = logging.getLogger(__name__)


def train_step(work_dir: str) -> dict[str, Any]:
    """Fit a challenger model and stage it on disk with its offline metrics."""
    model, metrics, params = fit_and_evaluate("challenger")
    staging = Path(work_dir)
    staging.mkdir(parents=True, exist_ok=True)
    artifact = staging / "challenger.joblib"
    joblib.dump(model, artifact)
    logger.info("trained challenger metrics=%s", metrics)
    return {"artifact": str(artifact), "metrics": metrics, "params": params}


def register_step(
    trained: dict[str, Any],
    registry_dir: str,
    model_name: str,
    mlflow_tracking_uri: str | None = None,
    database_url: str | None = None,
) -> dict[str, Any]:
    """Register the staged model. On an empty registry, register a baseline first as production.

    With ``database_url`` the model goes into the Postgres registry that every gateway
    replica reads (migrations are applied first).
    """
    pool = None
    if database_url:
        from app.db import make_pool, migrate

        pool = make_pool(database_url, max_size=2, application_name="model-serving-pipeline")
        migrate(pool)
    try:
        return _register(trained, build_registry(
            registry_dir, model_name, mlflow_tracking_uri, pool=pool, actor="pipeline"
        ))
    finally:
        if pool is not None:
            pool.close()


def _register(trained: dict[str, Any], registry: Any) -> dict[str, Any]:
    bootstrapped = None
    if registry.get_production() is None:
        model, metrics, params = fit_and_evaluate("baseline")
        base = registry.register(model, metrics, params, "Random forest baseline")
        registry.set_production(base.version)
        bootstrapped = base.version
    model = joblib.load(trained["artifact"])
    mv = registry.register(
        model, trained["metrics"], trained["params"], "Scaled logistic regression challenger (pipeline)"
    )
    return {
        "candidate_version": mv.version,
        "production_version": registry.get_production(),
        "bootstrapped_baseline": bootstrapped,
        "metrics": mv.metrics,
    }


def start_shadow_step(
    registered: dict[str, Any],
    serving_url: str | None,
    admin_token: str | None,
    state_file: str,
) -> dict[str, Any]:
    """Put the new candidate in shadow mode.

    If the gateway is reachable, call its admin API. Otherwise write the router state
    file so the gateway starts with the candidate in shadow mode on its next start.
    """
    candidate = registered["candidate_version"]
    payload = {"candidate_version": candidate, "mode": "shadow"}
    if serving_url and admin_token:
        try:
            resp = httpx.post(
                f"{serving_url.rstrip('/')}/admin/router",
                json=payload,
                headers={"X-Admin-Token": admin_token},
                timeout=5,
            )
            resp.raise_for_status()
            return {"applied_via": "admin_api", "router": resp.json()}
        except httpx.HTTPError as exc:
            logger.info("gateway not reachable (%s); writing router state file", exc)
    path = Path(state_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({**payload, "canary_percent": 0.0}, indent=2, sort_keys=True))
    return {"applied_via": "state_file", "state_file": str(path), "router": payload}

