# Structured logging: the stdlib logging module configured once to write JSON lines, with a
# correlation id carried in a context variable so every log line of a request shares it.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import contextvars
import json
import logging
import os
import sys
from datetime import UTC, datetime

correlation_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("correlation_id", default=None)

# Attributes every LogRecord has; anything else passed through `extra=` is written as a field.
_STANDARD = set(vars(logging.LogRecord("x", 0, "x", 0, "x", None, None))) | {"message", "asctime"}
# Field names that must never reach a log line, whatever a caller passes in `extra=`.
_SECRET_KEYS = {"api_key", "password", "authorization", "token", "x-api-key"}

_configured = False


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        line = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        cid = correlation_id.get()
        if cid:
            line["correlation_id"] = cid
        for key, value in record.__dict__.items():
            if key in _STANDARD or key.startswith("_"):
                continue
            line[key] = "[redacted]" if key.lower() in _SECRET_KEYS else value
        if record.exc_info:
            line["exc"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str)


def configure(level: str | None = None, stream=None) -> None:
    """Configure the root logger once (idempotent). LLMOBS_LOG_LEVEL overrides the default INFO."""
    global _configured
    if _configured:
        return
    handler = logging.StreamHandler(stream or sys.stderr)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel((level or os.environ.get("LLMOBS_LOG_LEVEL", "INFO")).upper())
    # Client libraries are chatty at INFO (every HTTP call); keep them at WARNING.
    for noisy in ("httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    _configured = True
