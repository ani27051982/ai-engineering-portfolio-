# Author: Animesh Kumar Dubey

"""The offline stand-in generator. Labelled as a stand-in everywhere it is shown.

1. If a retrieved verified example (curated, or approved from user feedback) asks the
   same question (same words after normalisation), its SQL is reused as is.
2. Otherwise the rule planner (planner.py) reads the question against the semantic
   layer and renders SQL, or refuses with a reason.

Repairs are mechanical: an unknown column or table is replaced by the closest known name,
and an empty result whose SQL compares against a string literal is retried with the
literal matched to a known value (case and spelling). Anything else is not repaired.
"""

from __future__ import annotations

import difflib
import re

from ..retrieval import SchemaContext
from ..semantic import SemanticLayer
from .models import Generation, SqlDraft
from .planner import Planner, Refusal, SqlRenderer

_KEY_RE = re.compile(r"[^a-z0-9]+")
_MISSING_COLUMN = (
    re.compile(r'column "?(?:\w+\.)?(\w+)"? does not exist', re.IGNORECASE),
    re.compile(r'Referenced column "(\w+)" not found', re.IGNORECASE),
    re.compile(r'column "?(\w+)"? not found', re.IGNORECASE),
)
_MISSING_TABLE = (
    re.compile(r'relation "?(?:\w+\.)?(\w+)"? does not exist', re.IGNORECASE),
    re.compile(r"Table with name (\w+) does not exist", re.IGNORECASE),
    re.compile(r"table (\w+) is not in the warehouse", re.IGNORECASE),
)
_LITERAL = re.compile(r"'((?:[^']|'')*)'")


def question_key(text: str) -> str:
    return _KEY_RE.sub(" ", text.lower()).strip()


class StandInGenerator:
    name = "stand-in-rules"
    is_stand_in = True

    def __init__(self, layer: SemanticLayer, values: dict[tuple[str, str], list[str]] | None = None) -> None:
        self.layer = layer
        self.values = values or {}
        self.planner = Planner(layer, self.values)
        self.renderer = SqlRenderer(layer)
        self._columns = sorted({c.name for c in layer.all_columns()})
        self._known_values = sorted({v for vals in self.values.values() for v in vals})

    def generate(self, question: str, context: SchemaContext) -> Generation:
        key = question_key(question)
        for example in context.examples:
            if question_key(example["question"]) == key:
                draft = SqlDraft(
                    sql=example["sql"],
                    tables_used=[],
                    assumptions=[f"Reused verified example {example['example_id']} for the same question."],
                )
                return Generation(draft, self.name, "standin.v1", context.metrics, example["example_id"])
        try:
            plan = self.planner.plan(question)
        except Refusal as exc:
            return Generation(SqlDraft(cannot_answer=str(exc)), self.name, "standin.v1")
        sql, tables = self.renderer.render(plan)
        draft = SqlDraft(sql=sql, tables_used=tables, assumptions=plan.assumptions)
        return Generation(draft, self.name, "standin.v1", plan.definitions)

    def repair(self, question: str, context: SchemaContext, sql: str, problem: str) -> Generation | None:
        fixed = self._fix_names(sql, problem)
        if fixed is None and ("no rows" in problem or "empty" in problem):
            fixed = self._fix_literals(sql)
        if fixed is None or fixed == sql:
            return None
        draft = SqlDraft(sql=fixed, assumptions=[f"Repaired after: {problem[:200]}"])
        return Generation(draft, self.name, "standin.v1")

    def _fix_names(self, sql: str, problem: str) -> str | None:
        for pattern in _MISSING_COLUMN:
            m = pattern.search(problem)
            if m:
                return _replace_word(sql, m.group(1), difflib.get_close_matches(m.group(1), self._columns, 1, 0.6))
        for pattern in _MISSING_TABLE:
            m = pattern.search(problem)
            if m:
                return _replace_word(
                    sql, m.group(1), difflib.get_close_matches(m.group(1), list(self.layer.tables), 1, 0.6)
                )
        return None

    def _fix_literals(self, sql: str) -> str | None:
        lowered = {v.lower(): v for v in self._known_values}
        changed = False

        def swap(m: re.Match[str]) -> str:
            nonlocal changed
            raw = m.group(1).replace("''", "'")
            if raw in self._known_values:
                return m.group(0)
            match = lowered.get(raw.lower()) or lowered.get(raw.lower().replace(" ", "_"))
            if match is None:
                close = difflib.get_close_matches(raw.lower(), list(lowered), 1, 0.75)
                match = lowered[close[0]] if close else None
            if match is None:
                return m.group(0)
            changed = True
            return "'" + match.replace("'", "''") + "'"

        fixed = _LITERAL.sub(swap, sql)
        return fixed if changed else None


def _replace_word(sql: str, wrong: str, candidates: list[str]) -> str | None:
    if not candidates:
        return None
    return re.sub(rf"\b{re.escape(wrong)}\b", candidates[0], sql)
