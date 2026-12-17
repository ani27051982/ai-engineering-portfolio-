# Parsing and validating a processor settlement file (CSV) before it is reconciled.
#
# Author: Animesh Kumar Dubey

"""Settlement file format (header required, column order free, extra columns ignored)::

    processor_ref,payment_id,amount,currency,status,settled_at
    psp_3f9c...,6c1e...,1999,USD,SETTLED,2026-12-16T10:00:00Z

``amount`` is an integer in minor units; ``status`` must be SETTLED (the processor's file
lists settled captures only); ``settled_at`` is an ISO 8601 date or time. At least one of
``payment_id`` and ``processor_ref`` must be set. Any malformed row rejects the whole file
with 400 and the line number, so a half-read file is never reconciled.
"""

from __future__ import annotations

import csv
import io
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime

from .errors import ProblemError
from .money import MAX_AMOUNT

COLUMNS = ("processor_ref", "payment_id", "amount", "currency", "status", "settled_at")
OUTCOMES = (
    "matched",
    "amount_mismatch",
    "currency_mismatch",
    "missing_in_ledger",
    "missing_in_file",
    "duplicate_in_file",
    "already_settled",
)
MAX_ROWS = 100_000
_CURRENCY = re.compile(r"^[A-Z]{3}$")
_AMOUNT = re.compile(r"^[0-9]{1,13}$")


@dataclass(frozen=True)
class SettlementRow:
    line: int
    processor_ref: str
    payment_id: str
    amount: int
    currency: str
    settled_at: str


def invalid_file(detail: str, line: int | None = None) -> ProblemError:
    extra = {"line": line} if line is not None else {}
    return ProblemError(400, "invalid_settlement_file", detail, **extra)


def is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return len(value) == 36


def _parse_time(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        try:
            date.fromisoformat(value)
            return True
        except ValueError:
            return False


def parse_settlement_file(data: bytes) -> list[SettlementRow]:
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise invalid_file(f"file is not UTF-8: {exc}") from exc
    if not text.strip():
        raise invalid_file("file is empty; a header line is required")
    reader = csv.DictReader(io.StringIO(text))
    header = [h.strip() for h in (reader.fieldnames or [])]
    missing = [c for c in COLUMNS if c not in header]
    if missing:
        raise invalid_file(f"header is missing column(s): {', '.join(missing)}", line=1)
    reader.fieldnames = header
    rows: list[SettlementRow] = []
    for record in reader:
        line = reader.line_num
        if len(rows) >= MAX_ROWS:
            raise invalid_file(f"file has more than {MAX_ROWS} rows")
        if None in record or any(record.get(c) is None for c in COLUMNS):
            raise invalid_file("wrong number of fields", line=line)
        values = {c: (record[c] or "").strip() for c in COLUMNS}
        if not any(values.values()):
            continue  # blank line
        if not values["payment_id"] and not values["processor_ref"]:
            raise invalid_file("payment_id or processor_ref is required", line=line)
        if not _AMOUNT.match(values["amount"]) or not 0 < int(values["amount"]) <= MAX_AMOUNT:
            raise invalid_file(f"amount must be an integer in minor units, got {values['amount']!r}", line=line)
        if not _CURRENCY.match(values["currency"]):
            raise invalid_file(f"currency must be a 3 letter code, got {values['currency']!r}", line=line)
        if values["status"].upper() != "SETTLED":
            raise invalid_file(f"status must be SETTLED, got {values['status']!r}", line=line)
        if not _parse_time(values["settled_at"]):
            raise invalid_file(f"settled_at must be an ISO 8601 date or time, got {values['settled_at']!r}", line=line)
        rows.append(
            SettlementRow(
                line,
                values["processor_ref"],
                values["payment_id"],
                int(values["amount"]),
                values["currency"],
                values["settled_at"],
            )
        )
    return rows
