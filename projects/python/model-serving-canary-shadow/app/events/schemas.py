# Author: Animesh Kumar Dubey

"""Versioned JSON Schemas for event payloads, loaded from the project's schemas/ folder.

A file is named ``<event type>.v<version>.json``. Producers write the newest version of
each type and put it in the ``schema-version`` header; consumers accept every version
that has a file. The schemas are closed (additionalProperties false), so a new optional
field is added to the existing file and reaches the consumers before any producer sends
it. A breaking change ships as a new file (v2) that consumers learn first, and v1 is
removed only after nothing produces it any more.
"""

from __future__ import annotations

import json
import os
import re
import threading
from pathlib import Path

from jsonschema import Draft202012Validator

_FILE = re.compile(r"^(?P<type>[a-z_]+(?:\.[a-z_]+)+)\.v(?P<version>\d+)\.json$")


class SchemaError(ValueError):
    """The payload does not match its schema, or the type or version is unknown."""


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
            self._validators[(match["type"], int(match["version"]))] = Draft202012Validator(schema)
        if not self._validators:
            raise SchemaError(f"no event schemas found in {self.directory}")

    def types(self) -> list[str]:
        return sorted({t for t, _ in self._validators})

    def versions(self, event_type: str) -> list[int]:
        return sorted(v for t, v in self._validators if t == event_type)

    def latest(self, event_type: str) -> int:
        versions = self.versions(event_type)
        if not versions:
            raise SchemaError(f"no schema for event type {event_type!r}")
        return versions[-1]

    def validate(self, event_type: str, version: int, payload: object) -> None:
        validator = self._validators.get((event_type, version))
        if validator is None:
            raise SchemaError(f"no schema for {event_type} v{version}")
        errors = sorted(validator.iter_errors(payload), key=lambda e: list(e.absolute_path))
        if errors:
            first = errors[0]
            where = "/".join(str(p) for p in first.absolute_path) or "(root)"
            raise SchemaError(f"{event_type} v{version} invalid at {where}: {first.message}")


_default: SchemaRegistry | None = None
_lock = threading.Lock()


def registry() -> SchemaRegistry:
    global _default
    with _lock:
        if _default is None:
            _default = SchemaRegistry()
        return _default
