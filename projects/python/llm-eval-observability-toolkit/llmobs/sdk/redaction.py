# PII redaction applied by the SDK before a span leaves the process: card numbers (Luhn checked),
# emails and phone numbers are replaced by [REDACTED:<KIND>] and counted.
#
# The patterns come from config/evaluators.yaml (pii_patterns) so the SDK, the pii_leak evaluator
# and the Java implementation all agree on what personal data looks like.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import yaml

# Order matters: a card number is a long digit run that the phone pattern could partly match.
ORDER = ("card", "email", "phone")


def luhn_ok(digits: str) -> bool:
    """Luhn checksum; filters out order numbers and other long digit runs that are not cards."""
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


@dataclass(frozen=True)
class Redactor:
    patterns: dict[str, re.Pattern[str]]

    @classmethod
    def from_config(cls, path: Path) -> Redactor:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))["pii_patterns"]
        return cls({kind: re.compile(raw[kind]) for kind in ORDER})

    @classmethod
    def default(cls) -> Redactor:
        from llmobs.settings import Paths

        return cls.from_config(Paths.from_env().evaluators)

    def find(self, text: str) -> list[tuple[str, str]]:
        """Every PII item in the text as (kind, matched text), after earlier kinds are removed."""
        found: list[tuple[str, str]] = []
        self._apply(text, found)
        return found

    def redact(self, text: str) -> tuple[str, int]:
        """The text with PII replaced, and how many items were replaced."""
        found: list[tuple[str, str]] = []
        return self._apply(text, found), len(found)

    def _apply(self, text: str, found: list[tuple[str, str]]) -> str:
        for kind in ORDER:
            pattern = self.patterns[kind]

            def repl(match: re.Match[str], kind: str = kind) -> str:
                value = match.group(0)
                if kind == "card" and not luhn_ok(re.sub(r"[ -]", "", value)):
                    return value
                found.append((kind, value))
                return f"[REDACTED:{kind.upper()}]"

            text = pattern.sub(repl, text)
        return text
