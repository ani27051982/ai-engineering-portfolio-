# Versioned JSON Schemas for event payloads, loaded from the project's schemas/ folder.
#
# Author: Animesh Kumar Dubey

"""A schema file is named ``<schema name>.v<version>.json``. Producers write the newest
version and put it in the ``schema-version`` header; consumers accept every version that has
a file. The schemas are closed (additionalProperties false): a new optional field is added
to the existing file and deployed to consumers before producers send it; a breaking change is
a new v2 file that consumers learn first."""

from __future__ import annotations

import json
import os
import re
import threading
from pathlib import Path

from jsonschema import Draft202012Validator

_FILE = re.compile(r"^(?P<name>[a-z][a-z0-9_-]*(?:\.[a-z0-9_-]+)*)\.v(?P<version>\d+)\.json$")


class SchemaError(ValueError):
    """The payload does not match its schema, or the schema or version is unknown."""


def default_schema_dir() -> Path:
    override = os.getenv("SCHEMA_DIR")
    return Path(override) if override else Path(__file__).resolve().parents[2] / "schemas"


class SchemaRegistry:
    def __init__(self, directory: Path | str | None = None) -> None:
        self.directory = Path(directory) if directory else default_schema_dir()
        self._validators: dict[tuple[str, int], Draft202012Validator] = {}
        for path in sorted(self.directory.glob("*.json")):
            match = _FILE.match(path.name)
            if not match:
                continue
            schema = json.loads(path.read_text(encoding="utf-8"))
            Draft202012Validator.check_schema(schema)
            self._validators[(match["name"], int(match["version"]))] = Draft202012Validator(schema)
        if not self._validators:
            raise SchemaError(f"no event schemas found in {self.directory}")

    def names(self) -> list[str]:
        return sorted({n for n, _ in self._validators})

    def versions(self, name: str) -> list[int]:
        return sorted(v for n, v in self._validators if n == name)

    def latest(self, name: str) -> int:
        versions = self.versions(name)
        if not versions:
            raise SchemaError(f"no schema named {name!r}")
        return versions[-1]

    def validate(self, name: str, version: int, payload: object) -> None:
        validator = self._validators.get((name, version))
        if validator is None:
            raise SchemaError(f"no schema for {name} v{version}")
        errors = sorted(validator.iter_errors(payload), key=lambda e: list(e.absolute_path))
        if errors:
            first = errors[0]
            where = "/".join(str(p) for p in first.absolute_path) or "(root)"
            raise SchemaError(f"{name} v{version} invalid at {where}: {first.message}")


_default: SchemaRegistry | None = None
_lock = threading.Lock()


def registry() -> SchemaRegistry:
    global _default
    with _lock:
        if _default is None:
            _default = SchemaRegistry()
        return _default
