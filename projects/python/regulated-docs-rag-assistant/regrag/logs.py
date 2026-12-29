# Logging set up once per process: JSON lines on stderr with a request id taken from a context
# variable, so every log line of one /v1/ask call can be correlated.
#
# Author: Animesh Kumar Dubey

"""Structured logging with the stdlib ``logging`` module.

``configure()`` installs one handler on the root logger. Extra fields passed with
``logger.info("...", extra={"fields": {...}})`` are merged into the JSON object. Secrets never
reach a log line: settings objects hide them in ``repr`` and the code never logs URLs with
credentials or raw questions that contain personal data.
"""

from __future__ import annotations

import contextvars
import json
import logging
import sys
import time
from typing import Any

request_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)
# the caller's own X-Request-ID on /v1/ask, whose request id is always made by the server
correlation_id_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("correlation_id", default=None)
_configured = False


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
            + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        rid = getattr(record, "request_id", None) or request_id_var.get()
        if rid:
            out["request_id"] = rid
        caller = correlation_id_var.get()
        if caller and caller != rid:
            out["correlation_id"] = caller
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            out.update(fields)
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str, sort_keys=False)


class TextFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = f"{record.levelname:<7} {record.name}: {record.getMessage()}"
        fields = getattr(record, "fields", None)
        if fields:
            base += " " + " ".join(f"{k}={v}" for k, v in fields.items())
        return base


def configure(level: str = "INFO", fmt: str = "json", *, force: bool = False) -> None:
    """Install the root handler once; later calls only change the level unless ``force``."""
    global _configured
    root = logging.getLogger()
    root.setLevel(level)
    if _configured and not force:
        return
    for h in list(root.handlers):
        if getattr(h, "_regrag", False):
            root.removeHandler(h)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter() if fmt == "json" else TextFormatter())
    handler._regrag = True  # type: ignore[attr-defined]
    root.addHandler(handler)
    # chatty libraries stay at WARNING
    for name in ("httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(name).setLevel(logging.WARNING)
    _configured = True


def log(logger: logging.Logger, level: int, msg: str, **fields: Any) -> None:
    logger.log(level, msg, extra={"fields": fields})
