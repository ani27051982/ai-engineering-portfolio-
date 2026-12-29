# Author: Animesh Kumar Dubey

"""The structured output every generator returns, and the parser for model replies."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..retrieval import SchemaContext
from ..text import storable

_JSON_OBJECT = re.compile(r"\{.*\}", re.DOTALL)
_FENCE = re.compile(r"^```(?:json|sql)?\s*|\s*```$")


class SqlDraft(BaseModel):
    """What a generator proposes. Validated strictly: unknown keys are ignored, but sql
    must be a string, tables_used and assumptions lists of strings."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    sql: str = ""
    tables_used: list[str] = Field(default_factory=list)
    assumptions: list[str] = Field(default_factory=list)
    cannot_answer: str | None = None

    @field_validator("sql")
    @classmethod
    def _strip_fences(cls, value: str) -> str:
        value = _FENCE.sub("", value.strip()).strip()
        return value.rstrip(";").strip()

    @field_validator("tables_used")
    @classmethod
    def _lower_tables(cls, value: list[str]) -> list[str]:
        return [v.strip().lower() for v in value if v.strip()]

    @field_validator("cannot_answer")
    @classmethod
    def _blank_is_none(cls, value: str | None) -> str | None:
        return value or None


def _storable(value: Any) -> Any:
    """A model can write \\u0000 or half a surrogate pair, which no store or response can carry."""
    if isinstance(value, str):
        return storable(value)
    if isinstance(value, list):
        return [_storable(v) for v in value]
    if isinstance(value, dict):
        return {k: _storable(v) for k, v in value.items()}
    return value


def parse_draft(text: str) -> SqlDraft:
    """Parse a model reply. Code fences and prose around the outermost JSON object are
    tolerated; anything else raises ValueError (pydantic's ValidationError included)."""
    candidate = _FENCE.sub("", text.strip())
    match = _JSON_OBJECT.search(candidate)
    if not match:
        raise ValueError("no JSON object in the reply")
    draft = SqlDraft.model_validate(_storable(json.loads(match.group(0))))
    if not draft.sql and not draft.cannot_answer:
        raise ValueError("the reply has neither sql nor cannot_answer")
    return draft


@dataclass
class Generation:
    """A draft plus where it came from (shown in the API response and the audit event)."""

    draft: SqlDraft
    generator: str
    prompt_version: str = ""
    definitions: list[str] = field(default_factory=list)
    example_id: str | None = None
    usage: dict[str, float | int] = field(default_factory=dict)


class Generator(Protocol):
    name: str
    is_stand_in: bool

    def generate(self, question: str, context: SchemaContext) -> Generation: ...

    def repair(self, question: str, context: SchemaContext, sql: str, problem: str) -> Generation | None: ...
