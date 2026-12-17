# Structured logging: the stdlib logging module configured once to write JSON lines, with
# the request id of the current HTTP request attached to every record.
#
# Author: Animesh Kumar Dubey

"""JSON line logging.

``configure_logging()`` is called once per process (API, relay, consumer, demo). Every
record carries ``ts``, ``level``, ``logger``, ``msg`` and, inside an HTTP request, the
``request_id`` from a context variable. Extra fields passed with ``extra={"fields": {...}}``
are merged into the line. ``LOG_FORMAT=text`` switches to a plain format for local reading.
Secrets are never passed to the logger; settings hide passwords in their repr.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import sys
from datetime import UTC, datetime
from typing import Any

request_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)

_configured = False


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        line: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        request_id = getattr(record, "request_id", None) or request_id_var.get()
        if request_id:
            line["request_id"] = request_id
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            line.update(fields)
        if record.exc_info:
            line["exc"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str, separators=(",", ":"))


class _RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not getattr(record, "request_id", None):
            record.request_id = request_id_var.get() or "-"
        return True


def configure_logging(level: str | None = None, fmt: str | None = None, stream: Any = None) -> None:
    """Configure the root logger once. Later calls are no-ops unless ``force`` style
    arguments differ (tests call it with a stream to capture output)."""
    global _configured
    level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    fmt = (fmt or os.getenv("LOG_FORMAT", "json")).lower()
    if _configured and stream is None:
        return
    handler = logging.StreamHandler(stream or sys.stderr)
    if fmt == "text":
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s [%(request_id)s] %(message)s"))
        handler.addFilter(_RequestIdFilter())
    else:
        handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    for old in list(root.handlers):
        root.removeHandler(old)
    root.addHandler(handler)
    root.setLevel(level)
    # uvicorn's access log duplicates the request log written by the middleware.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    _configured = True


def log_fields(**fields: Any) -> dict[str, Any]:
    """``logger.info("...", extra=log_fields(payment_id=...))``"""
    return {"fields": fields}
