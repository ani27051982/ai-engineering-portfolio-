# Author: Animesh Kumar Dubey

"""``PostgresRegistry``: the ``ModelRegistry`` protocol on PostgreSQL.

* ``model_versions`` holds one row per version: offline metrics and training params as
  JSONB, and the joblib artifact either in the row (bytea, the default) or as a path on
  shared storage (``ARTIFACT_DIR``) with its SHA-256, which is checked on every load.
* ``registered_models`` holds the production pointer and the rollback stack. Every
  change takes ``SELECT ... FOR UPDATE`` on that row, so concurrent registrations get
  distinct version numbers and promotions from different replicas serialise.
* ``model_release_audit`` is append only: register, promote and rollback, with who did
  it and the gate evidence for a promotion.

Every statement is parameterised. Artifacts are pickles (joblib), so the database is
inside the same trust boundary as the file registry: only the training job writes it.
"""

from __future__ import annotations

import hashlib
import io
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

import joblib

from .registry import _VERSION_RE, ANY, ModelVersion, RegistryError, check_expected

logger = logging.getLogger(__name__)


def _number(version: str) -> int:
    match = _VERSION_RE.match(version or "")
    if not match:
        raise RegistryError(f"unknown model version: {version}")
    return int(match.group(1))


def _name(number: int | None) -> str | None:
    return None if number is None else f"v{number}"


def _iso(ts: Any) -> str:
    return ts.isoformat(timespec="seconds")


class PostgresRegistry:
    records_audit = True

    def __init__(self, pool: Any, model_name: str, *, artifact_dir: Path | str | None = None,
                 actor: str | None = None) -> None:
        self.pool = pool
        self.model_name = model_name
        self.artifact_dir = Path(artifact_dir) if artifact_dir else None
        self.actor = actor

    # ---- versions -------------------------------------------------------------
    def register(
        self,
        model: Any,
        metrics: dict[str, float] | None = None,
        params: dict[str, Any] | None = None,
        description: str = "",
    ) -> ModelVersion:
        from psycopg.types.json import Jsonb

        buf = io.BytesIO()
        joblib.dump(model, buf)
        blob = buf.getvalue()
        digest = hashlib.sha256(blob).hexdigest()
        with self.pool.connection() as conn:
            conn.execute(
                "INSERT INTO registered_models (model_name) VALUES (%s) "
                "ON CONFLICT (model_name) DO NOTHING",
                (self.model_name,),
            )
            conn.execute(
                "SELECT 1 FROM registered_models WHERE model_name = %s FOR UPDATE",
                (self.model_name,),
            )
            (number,) = conn.execute(
                "SELECT coalesce(max(version_number), 0) + 1 FROM model_versions "
                "WHERE model_name = %s",
                (self.model_name,),
            ).fetchone()
            uri = self._write_artifact(number, blob) if self.artifact_dir else None
            row = conn.execute(
                """INSERT INTO model_versions
                       (model_name, version_number, description, metrics, params,
                        artifact, artifact_uri, artifact_sha256, artifact_bytes)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                   RETURNING created_at""",
                (self.model_name, number, description, Jsonb(dict(metrics or {})),
                 Jsonb(dict(params or {})), None if uri else blob, uri, digest, len(blob)),
            ).fetchone()
            self._audit(conn, "register", None, number, {"artifact_bytes": len(blob)})
        logger.info("registered %s/v%d in Postgres", self.model_name, number)
        return ModelVersion(
            version=f"v{number}",
            created_at=_iso(row[0]),
            metrics=dict(metrics or {}),
            params=dict(params or {}),
            description=description,
        )

    def _write_artifact(self, number: int, blob: bytes) -> str:
        target = self.artifact_dir / self.model_name / f"v{number}" / "model.joblib"
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".tmp-")
        with os.fdopen(fd, "wb") as fh:
            fh.write(blob)
        os.replace(tmp, target)
        return str(target)

    @staticmethod
    def _to_version(row: tuple) -> ModelVersion:
        number, created_at, description, metrics, params = row
        return ModelVersion(
            version=f"v{number}",
            created_at=_iso(created_at),
            metrics=dict(metrics),
            params=dict(params),
            description=description,
        )

    _COLUMNS = "version_number, created_at, description, metrics, params"

    def list_versions(self) -> list[ModelVersion]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                f"SELECT {self._COLUMNS} FROM model_versions WHERE model_name = %s "
                "ORDER BY version_number",
                (self.model_name,),
            ).fetchall()
        return [self._to_version(r) for r in rows]

    def get_version(self, version: str) -> ModelVersion:
        number = _number(version)
        with self.pool.connection() as conn:
            row = conn.execute(
                f"SELECT {self._COLUMNS} FROM model_versions "
                "WHERE model_name = %s AND version_number = %s",
                (self.model_name, number),
            ).fetchone()
        if row is None:
            raise RegistryError(f"unknown model version: {version}")
        return self._to_version(row)

    def load(self, version: str) -> Any:
        number = _number(version)
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT artifact, artifact_uri, artifact_sha256 FROM model_versions "
                "WHERE model_name = %s AND version_number = %s",
                (self.model_name, number),
            ).fetchone()
        if row is None:
            raise RegistryError(f"unknown model version: {version}")
        artifact, uri, expected = row
        blob = bytes(artifact) if artifact is not None else Path(uri).read_bytes()
        if hashlib.sha256(blob).hexdigest() != expected.strip():
            raise RegistryError(f"artifact of {version} does not match its stored SHA-256")
        return joblib.load(io.BytesIO(blob))

    # ---- production pointer ---------------------------------------------------
    def _pointer(self, conn: Any, lock: bool = False) -> tuple[int | None, list[int]] | None:
        row = conn.execute(
            "SELECT production_version, production_history FROM registered_models "
            "WHERE model_name = %s" + (" FOR UPDATE" if lock else ""),
            (self.model_name,),
        ).fetchone()
        return (row[0], list(row[1])) if row else None

    def get_production(self) -> str | None:
        with self.pool.connection() as conn:
            pointer = self._pointer(conn)
        return _name(pointer[0]) if pointer else None

    def production_history(self) -> list[str]:
        with self.pool.connection() as conn:
            pointer = self._pointer(conn)
        return [f"v{n}" for n in pointer[1]] if pointer else []

    def set_production(self, version: str, *, expected: Any = ANY,
                       details: dict[str, Any] | None = None) -> None:
        number = _number(version)
        with self.pool.connection() as conn:
            pointer = self._pointer(conn, lock=True)
            exists = conn.execute(
                "SELECT 1 FROM model_versions WHERE model_name = %s AND version_number = %s",
                (self.model_name, number),
            ).fetchone()
            if pointer is None or exists is None:
                raise RegistryError(f"unknown model version: {version}")
            current, history = pointer
            check_expected(_name(current), expected)
            if current == number:
                return
            if current is not None:
                history.append(current)
            conn.execute(
                "UPDATE registered_models SET production_version = %s, "
                "production_history = %s, updated_at = now() WHERE model_name = %s",
                (number, history, self.model_name),
            )
            self._audit(conn, "promote", current, number, details or {})

    def rollback_production(self, *, expected: Any = ANY) -> str:
        with self.pool.connection() as conn:
            pointer = self._pointer(conn, lock=True)
            check_expected(_name(pointer[0]) if pointer else None, expected)
            if not pointer or not pointer[1]:
                raise RegistryError("no earlier production version to roll back to")
            current, history = pointer
            previous = history.pop()
            conn.execute(
                "UPDATE registered_models SET production_version = %s, "
                "production_history = %s, updated_at = now() WHERE model_name = %s",
                (previous, history, self.model_name),
            )
            self._audit(conn, "rollback", current, previous, {})
        return f"v{previous}"

    # ---- audit ----------------------------------------------------------------
    def _audit(self, conn: Any, action: str, from_n: int | None, to_n: int | None,
               details: dict[str, Any]) -> None:
        from psycopg.types.json import Jsonb

        conn.execute(
            "INSERT INTO model_release_audit "
            "(model_name, action, from_version, to_version, actor, details) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (self.model_name, action, from_n, to_n, self.actor, Jsonb(details)),
        )

    def audit_log(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute(
                "SELECT action, from_version, to_version, actor, details, occurred_at "
                "FROM model_release_audit WHERE model_name = %s "
                "ORDER BY occurred_at DESC, id DESC LIMIT %s",
                (self.model_name, limit),
            ).fetchall()
        return [
            {
                "action": action,
                "from_version": f"v{f}" if f is not None else None,
                "to_version": f"v{t}" if t is not None else None,
                "actor": actor,
                "details": details,
                "at": _iso(at),
            }
            for action, f, t, actor, details, at in rows
        ]
