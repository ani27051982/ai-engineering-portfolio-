# Author: Animesh Kumar Dubey

"""Hash-chained audit entries (the scheme of the mcp-tool-server project, in Python).

Each entry stores ``prev_hash`` (the previous entry's hash) and ``hash``, the SHA-256 of the
canonical JSON of every other field. Editing, deleting, inserting or reordering an entry breaks
the chain at that point; ``verify_chain`` finds where. Truncating the tail is only detectable
against a head hash kept elsewhere, which is why /readyz and the CLI report the head.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
from datetime import UTC, datetime
from typing import Any

GENESIS_HASH = "0" * 64
_SECRET_KEY = re.compile(r"pass(word)?|secret|token|api[_-]?key|authorization|credential", re.I)
MAX_STRING = 300


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def redact(value: Any, depth: int = 0) -> Any:
    """Copy of tool or action arguments for the audit log: credential-like keys are masked and
    long strings are shortened."""
    if isinstance(value, str):
        return value if len(value) <= MAX_STRING else value[:MAX_STRING] + "...[truncated]"
    if depth >= 4:
        return "[truncated]"
    if isinstance(value, dict):
        return {
            k: "[REDACTED]" if _SECRET_KEY.search(str(k)) else redact(v, depth + 1)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact(v, depth + 1) for v in value[:20]]
    return value


def format_ts(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


AUDIT_FIELDS = (
    "seq",
    "ts",
    "incident_id",
    "run_id",
    "actor",
    "kind",
    "name",
    "args",
    "outcome",
    "reason",
    "prev_hash",
)


def entry_hash(entry: dict[str, Any]) -> str:
    body = {k: entry.get(k) for k in AUDIT_FIELDS}
    return hashlib.sha256(canonical_json(body).encode()).hexdigest()


def build_entry(record: dict[str, Any], seq: int, prev_hash: str, ts: datetime) -> dict[str, Any]:
    entry = {
        "seq": seq,
        "ts": format_ts(ts),
        "incident_id": record.get("incident_id"),
        "run_id": record.get("run_id"),
        "actor": record["actor"],
        "kind": record["kind"],
        "name": record["name"],
        "args": redact(record.get("args") or {}),
        "outcome": record["outcome"],
        "reason": record.get("reason"),
        "prev_hash": prev_hash,
    }
    entry["hash"] = entry_hash(entry)
    return entry


def verify_chain(
    entries: list[dict[str, Any]], after_seq: int = 0, prev: str = GENESIS_HASH
) -> tuple[bool, str]:
    """(ok, message); entries in seq order, following entry ``after_seq`` with hash ``prev``."""
    for expected_seq, entry in enumerate(entries, start=after_seq + 1):
        if entry["seq"] != expected_seq:
            return False, f"gap or reorder at seq {entry['seq']} (expected {expected_seq})"
        if entry["prev_hash"] != prev:
            return False, f"entry {entry['seq']} does not link to entry {entry['seq'] - 1}"
        if entry_hash(entry) != entry["hash"]:
            return False, f"entry {entry['seq']} was modified (hash mismatch)"
        prev = entry["hash"]
    return True, f"{after_seq + len(entries)} entries verified, head {prev[:12]}"


class ChainVerifier:
    """Verifies the log of a store in pages and remembers how far it got, so asking again only
    reads what was appended since. A new one (``verify-audit``, a restart) starts from entry 1."""

    PAGE = 1000

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seq = 0
        self._head = GENESIS_HASH

    def verify(self, store: Any) -> tuple[bool, str]:
        with self._lock:
            while True:
                page = store.audit_entries(after_seq=self._seq, limit=self.PAGE)
                ok, message = verify_chain(page, self._seq, self._head)
                if not ok:
                    return False, message
                if page:
                    self._seq, self._head = page[-1]["seq"], page[-1]["hash"]
                if len(page) < self.PAGE:
                    return True, message


def modified_entry(entries: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The first of these entries whose content no longer has the hash it was stored with."""
    return next((e for e in entries if entry_hash(e) != e["hash"]), None)
