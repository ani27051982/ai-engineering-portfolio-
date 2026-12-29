# Author: Animesh Kumar Dubey

"""Model registry abstraction.

The gateway only talks to the ``ModelRegistry`` protocol. Two implementations ship:

* ``LocalFileRegistry``: the default. Versions live on disk as joblib files with a
  JSON metadata file each, and a small aliases file records the production version
  and the history of earlier production versions (used for one step rollback).
* ``MlflowRegistry``: an adapter over the MLflow Model Registry. It is selected only
  when ``mlflow`` is importable and ``MLFLOW_TRACKING_URI`` is set.

A third, ``PostgresRegistry`` (``app/pg_registry.py``), is used when ``DATABASE_URL``
is set, so several gateway replicas share one registry.
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import joblib

logger = logging.getLogger(__name__)

_VERSION_RE = re.compile(r"^v(\d+)$")


class RegistryError(Exception):
    """Raised for missing versions or impossible registry operations."""


class ProductionChanged(RegistryError):
    """Production is not the version that the caller decided on any more."""


ANY = object()  # "expected" of set_production and rollback_production: do not compare


def check_expected(current: str | None, expected: Any) -> None:
    if expected is not ANY and current != expected:
        raise ProductionChanged(f"production is {current}, not {expected}: nothing was changed")


@dataclass
class ModelVersion:
    version: str
    created_at: str
    metrics: dict[str, float] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    description: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@runtime_checkable
class ModelRegistry(Protocol):
    def register(
        self,
        model: Any,
        metrics: dict[str, float] | None = None,
        params: dict[str, Any] | None = None,
        description: str = "",
    ) -> ModelVersion: ...

    def list_versions(self) -> list[ModelVersion]: ...

    def get_version(self, version: str) -> ModelVersion: ...

    def load(self, version: str) -> Any: ...

    def get_production(self) -> str | None: ...

    def set_production(self, version: str, *, expected: Any = ANY) -> None:
        """Make ``version`` production and push the old production onto the history.
        ``expected``: the current production, else ProductionChanged and no change."""

    def rollback_production(self, *, expected: Any = ANY) -> str:
        """Restore the most recent earlier production version and return it."""

    def production_history(self) -> list[str]: ...


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-", suffix=".json")
    with os.fdopen(fd, "w") as fh:
        json.dump(payload, fh, indent=2, sort_keys=True)
    os.replace(tmp, path)


class LocalFileRegistry:
    """File based registry: ``<root>/<model_name>/versions/vN/{model.joblib,meta.json}``."""

    def __init__(self, root: Path | str, model_name: str) -> None:
        self.root = Path(root)
        self.model_name = model_name
        self.model_dir = self.root / model_name
        self.versions_dir = self.model_dir / "versions"
        self.aliases_file = self.model_dir / "aliases.json"
        self._lock = threading.RLock()

    # ---- versions -------------------------------------------------------------
    def _version_numbers(self, unfinished: bool = False) -> list[int]:
        """``unfinished`` also counts folders of registrations that stopped half way."""
        if not self.versions_dir.exists():
            return []
        numbers = []
        for child in self.versions_dir.iterdir():
            match = _VERSION_RE.match(child.name)
            if match and (unfinished or (child / "meta.json").exists()):
                numbers.append(int(match.group(1)))
        return sorted(numbers)

    def register(
        self,
        model: Any,
        metrics: dict[str, float] | None = None,
        params: dict[str, Any] | None = None,
        description: str = "",
    ) -> ModelVersion:
        with self._lock:
            numbers = self._version_numbers(unfinished=True)
            version = f"v{(numbers[-1] + 1) if numbers else 1}"
            target = self.versions_dir / version
            target.mkdir(parents=True, exist_ok=False)
            joblib.dump(model, target / "model.joblib")
            meta = ModelVersion(
                version=version,
                created_at=_now(),
                metrics=dict(metrics or {}),
                params=dict(params or {}),
                description=description,
            )
            _atomic_write_json(target / "meta.json", meta.to_dict())
            logger.info("registered %s/%s", self.model_name, version)
            return meta

    def list_versions(self) -> list[ModelVersion]:
        return [self.get_version(f"v{n}") for n in self._version_numbers()]

    def get_version(self, version: str) -> ModelVersion:
        meta_file = self.versions_dir / version / "meta.json"
        if not _VERSION_RE.match(version) or not meta_file.exists():
            raise RegistryError(f"unknown model version: {version}")
        return ModelVersion(**json.loads(meta_file.read_text()))

    def load(self, version: str) -> Any:
        self.get_version(version)
        return joblib.load(self.versions_dir / version / "model.joblib")

    # ---- aliases --------------------------------------------------------------
    def _read_aliases(self) -> dict[str, Any]:
        if not self.aliases_file.exists():
            return {"production": None, "history": []}
        return json.loads(self.aliases_file.read_text())

    def get_production(self) -> str | None:
        return self._read_aliases().get("production")

    def production_history(self) -> list[str]:
        return list(self._read_aliases().get("history", []))

    def set_production(self, version: str, *, expected: Any = ANY) -> None:
        with self._lock:
            self.get_version(version)
            aliases = self._read_aliases()
            current = aliases.get("production")
            check_expected(current, expected)
            if current == version:
                return
            if current:
                aliases.setdefault("history", []).append(current)
            aliases["production"] = version
            _atomic_write_json(self.aliases_file, aliases)

    def rollback_production(self, *, expected: Any = ANY) -> str:
        with self._lock:
            aliases = self._read_aliases()
            check_expected(aliases.get("production"), expected)
            history = aliases.get("history", [])
            if not history:
                raise RegistryError("no earlier production version to roll back to")
            previous = history.pop()
            aliases["production"] = previous
            aliases["history"] = history
            _atomic_write_json(self.aliases_file, aliases)
            return previous


class MlflowRegistry:
    """Adapter over the MLflow Model Registry.

    Versions are exposed as ``vN`` where N is the MLflow model version number. The
    production pointer is the MLflow alias ``production``; the rollback history is kept
    as a JSON list in the registered model tag ``production_history``.

    The tests run it against an in-memory stand-in for the mlflow package, not a real server.
    """

    ALIAS = "production"
    HISTORY_TAG = "production_history"

    def __init__(self, tracking_uri: str, model_name: str) -> None:
        import mlflow
        from mlflow import MlflowClient

        mlflow.set_tracking_uri(tracking_uri)
        self._mlflow = mlflow
        self.client = MlflowClient()
        self.model_name = model_name

    @staticmethod
    def _number(version: str) -> str:
        match = _VERSION_RE.match(version)
        if not match:
            raise RegistryError(f"unknown model version: {version}")
        return match.group(1)

    def register(self, model, metrics=None, params=None, description="") -> ModelVersion:
        mlflow = self._mlflow
        with mlflow.start_run(run_name=f"{self.model_name}-train") as run:
            if params:
                mlflow.log_params(params)
            if metrics:
                mlflow.log_metrics(metrics)
            try:
                mlflow.sklearn.log_model(
                    model, name="model", registered_model_name=self.model_name
                )
            except TypeError:  # MLflow 2.x signature
                mlflow.sklearn.log_model(
                    model, artifact_path="model", registered_model_name=self.model_name
                )
        found = self.client.search_model_versions(
            f"name='{self.model_name}' and run_id='{run.info.run_id}'"
        )
        mv = found[0]
        if description:
            self.client.update_model_version(self.model_name, mv.version, description)
        return ModelVersion(
            version=f"v{mv.version}",
            created_at=_now(),
            metrics=dict(metrics or {}),
            params=dict(params or {}),
            description=description,
        )

    def _to_model_version(self, mv) -> ModelVersion:
        data = self.client.get_run(mv.run_id).data if mv.run_id else None
        created = datetime.fromtimestamp(mv.creation_timestamp / 1000, timezone.utc)
        return ModelVersion(
            version=f"v{mv.version}",
            created_at=created.isoformat(timespec="seconds"),
            metrics=dict(data.metrics) if data else {},
            params=dict(data.params) if data else {},
            description=mv.description or "",
        )

    def list_versions(self) -> list[ModelVersion]:
        found = self.client.search_model_versions(f"name='{self.model_name}'")
        return sorted(
            (self._to_model_version(mv) for mv in found),
            key=lambda m: int(self._number(m.version)),
        )

    def get_version(self, version: str) -> ModelVersion:
        try:
            mv = self.client.get_model_version(self.model_name, self._number(version))
        except Exception as exc:  # MlflowException
            raise RegistryError(f"unknown model version: {version}") from exc
        return self._to_model_version(mv)

    def load(self, version: str) -> Any:
        return self._mlflow.sklearn.load_model(
            f"models:/{self.model_name}/{self._number(version)}"
        )

    def get_production(self) -> str | None:
        try:
            mv = self.client.get_model_version_by_alias(self.model_name, self.ALIAS)
        except Exception:
            return None
        return f"v{mv.version}"

    def production_history(self) -> list[str]:
        try:
            tags = self.client.get_registered_model(self.model_name).tags
        except Exception:
            return []
        return json.loads(tags.get(self.HISTORY_TAG, "[]"))

    def _write_history(self, history: list[str]) -> None:
        self.client.set_registered_model_tag(
            self.model_name, self.HISTORY_TAG, json.dumps(history)
        )

    def set_production(self, version: str, *, expected: Any = ANY) -> None:
        current = self.get_production()
        check_expected(current, expected)
        if current == version:
            return
        history = self.production_history()
        if current:
            history.append(current)
        self.client.set_registered_model_alias(
            self.model_name, self.ALIAS, self._number(version)
        )
        self._write_history(history)

    def rollback_production(self, *, expected: Any = ANY) -> str:
        check_expected(self.get_production(), expected)
        history = self.production_history()
        if not history:
            raise RegistryError("no earlier production version to roll back to")
        previous = history.pop()
        self.client.set_registered_model_alias(
            self.model_name, self.ALIAS, self._number(previous)
        )
        self._write_history(history)
        return previous


def build_registry(
    registry_dir: Path | str,
    model_name: str,
    mlflow_tracking_uri: str | None = None,
    *,
    database_url: str | None = None,
    backend: str = "auto",
    pool: Any = None,
    artifact_dir: Path | str | None = None,
    actor: str | None = None,
) -> ModelRegistry:
    """Pick the registry.

    ``backend="auto"`` keeps the original order and adds Postgres: MLflow when it is
    installed and configured, else Postgres when a database URL (or pool) is given,
    else the local file registry. ``local``, ``postgres`` and ``mlflow`` force one: if it
    cannot be used, this raises instead of serving the models of another registry.
    """
    if backend == "mlflow" and not mlflow_tracking_uri:
        raise RegistryError("REGISTRY_BACKEND=mlflow needs MLFLOW_TRACKING_URI")
    if backend in ("auto", "mlflow") and mlflow_tracking_uri:
        try:
            import mlflow  # noqa: F401
        except ImportError:
            if backend == "mlflow":
                raise RegistryError("REGISTRY_BACKEND=mlflow, but mlflow is not installed "
                                    "(add it to requirements.txt)") from None
            logger.warning(
                "MLFLOW_TRACKING_URI is set but mlflow is not installed; "
                "falling back to the next registry option"
            )
        else:
            logger.info("using MLflow registry at %s", mlflow_tracking_uri)
            return MlflowRegistry(mlflow_tracking_uri, model_name)
    if backend == "postgres" or (backend == "auto" and (database_url or pool is not None)):
        from .pg_registry import PostgresRegistry

        if pool is None:
            if not database_url:
                raise RegistryError("the Postgres registry needs DATABASE_URL")
            from .db import make_pool

            pool = make_pool(database_url, max_size=4, application_name="model-serving-registry")
        logger.info("using Postgres registry for %s", model_name)
        return PostgresRegistry(pool, model_name, artifact_dir=artifact_dir, actor=actor)
    return LocalFileRegistry(registry_dir, model_name)
