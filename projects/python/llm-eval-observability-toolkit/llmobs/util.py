# Small shared helpers: deterministic hashing (unit(), ids), half-up rounding, nearest-rank
# percentiles, timestamp formatting and the check for values Postgres cannot store. The rules match
# docs/contract.md so the Python and Java implementations produce the same numbers.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hashlib
import math
import re
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

_TWO_64 = 2**64
# One span as compact JSON in UTF-8 (docs/contract.md); its Kafka message then stays under the usual
# 1 MB limit. The SDK cuts to it and the collector refuses more.
MAX_SPAN_BYTES = 900_000


def unit(key: str) -> float:
    """A number in [0, 1) from the first 8 bytes of SHA-256(key); the same in every language."""
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") / _TWO_64


def sha_hex(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def round_half_up(value: float | Decimal, places: int) -> float:
    """Round half away from zero (Python's round() is half-even; Java's HALF_UP is not)."""
    quantum = Decimal(1).scaleb(-places)
    return float(Decimal(str(value)).quantize(quantum, rounding=ROUND_HALF_UP))


def percentile(sorted_values: list[float], p: float) -> float | None:
    """Nearest-rank percentile over an ascending list; None for an empty list."""
    if not sorted_values:
        return None
    rank = math.ceil(p / 100.0 * len(sorted_values))
    return sorted_values[max(rank, 1) - 1]


def duration_ms(start_ns: int, end_ns: int) -> float:
    return round_half_up(Decimal(end_ns - start_ns) / Decimal(1_000_000), 3)


def ns_to_dt(ns: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=ns // 1000)


def dt_to_ns(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta = dt - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000


def iso(dt: datetime | None) -> str | None:
    """UTC ISO-8601 with milliseconds and Z, the one timestamp format of the API."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def iso_ns(ns: int) -> str:
    return iso(ns_to_dt(ns))  # type: ignore[return-value]


def parse_iso(text: str) -> datetime:
    """An ISO-8601 time in UTC (no offset means UTC); ValueError for anything else."""
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    try:
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    except OverflowError as exc:  # year 1 or 9999 with an offset
        raise ValueError(f"time out of range: {text}") from exc


_SURROGATE = re.compile("[\ud800-\udfff]")


def unstorable(value: Any) -> str | None:
    """Why a decoded JSON value cannot be stored (Postgres text and JSONB, JSON messages), or None.

    A NUL character and an unpaired surrogate are valid in JSON text but not in Postgres; NaN and
    Infinity are read by Python's json module although they are not JSON."""
    stack = [value]
    while stack:  # no recursion: the value comes from a client and may be nested deeply
        v = stack.pop()
        if isinstance(v, str):
            if "\x00" in v:
                return "holds a NUL character"
            if _SURROGATE.search(v):
                return "holds an unpaired surrogate"
        elif isinstance(v, dict):
            stack.extend(v.keys())
            stack.extend(v.values())
        elif isinstance(v, list):
            stack.extend(v)
        elif isinstance(v, int | float) and not isinstance(v, bool):
            try:
                finite = math.isfinite(v)
            except OverflowError:  # an integer too large for a double
                finite = False
            if not finite:
                return "holds a number that is not finite"
    return None


_WINDOW_RE = re.compile(r"^(\d+)([smhd])$")
_WINDOW_UNIT = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_window(text: str) -> timedelta:
    """'5m', '1h', '1d', '30s' -> timedelta; '0m' is allowed (alert rules with for: 0m)."""
    match = _WINDOW_RE.fullmatch(str(text).strip())
    if not match:
        raise ValueError(f"bad duration {text!r}: use a number and s, m, h or d, for example 5m")
    return timedelta(seconds=int(match.group(1)) * _WINDOW_UNIT[match.group(2)])


class DeterministicIds:
    """Trace and span ids from a seed string and global counters (demo and offline runs)."""

    def __init__(self, seed: str) -> None:
        self.seed = seed
        self._trace = 0
        self._span = 0

    def trace_id(self) -> str:
        value = sha_hex(f"{self.seed}|trace|{self._trace}")[:32]
        self._trace += 1
        return value

    def span_id(self) -> str:
        value = sha_hex(f"{self.seed}|span|{self._span}")[:16]
        self._span += 1
        return value
