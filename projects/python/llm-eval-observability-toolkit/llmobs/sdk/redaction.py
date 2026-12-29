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

# Digit groups joined by single spaces or hyphens: where a card number can hide behind an order
# number or in front of its expiry date ("4111 1111 1111 1111 12/27").
_DIGIT_GROUPS = re.compile(r"[0-9]+(?:[ -][0-9]+)*")
_GROUP = re.compile(r"[0-9]+")
_MIN_CARD, _MAX_CARD = 13, 19
_DOUBLED = bytes.maketrans(b"0123456789", b"0246813579")  # 2 * d, minus 9 when that has two digits


def luhn_ok(digits: str) -> bool:
    """Luhn checksum; filters out most order numbers and other long digit runs that are not cards."""
    backwards = digits.encode("ascii")[::-1]
    total = sum(backwards[0::2]) + sum(backwards[1::2].translate(_DOUBLED)) - ord("0") * len(backwards)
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

            def repl(match: re.Match[str], kind: str = kind) -> str:
                found.append((kind, match.group(0)))
                return f"[REDACTED:{kind.upper()}]"

            if kind == "card":
                text = _DIGIT_GROUPS.sub(lambda m: self._mask_cards(m.group(0), found), text)
            else:
                text = self.patterns[kind].sub(repl, text)
        return text

    def _mask_cards(self, run: str, found: list[tuple[str, str]]) -> str:
        """Mask every run of whole groups that matches the card pattern and passes the Luhn check; runs
        that overlap are one item, so no rest of the real number stays visible."""
        groups = [(m.start(), m.end()) for m in _GROUP.finditer(run)]
        cards: list[list[int]] = []
        for i, (start, _) in enumerate(groups):
            digits = ""
            for first, end in groups[i : i + _MAX_CARD]:
                digits += run[first:end]
                if len(digits) > _MAX_CARD:
                    break
                if len(digits) < _MIN_CARD or not luhn_ok(digits) or not self.patterns["card"].fullmatch(run, start, end):
                    continue
                if cards and start < cards[-1][1]:
                    cards[-1][1] = max(cards[-1][1], end)
                else:
                    cards.append([start, end])
        out, last = [], 0
        for start, end in cards:
            found.append(("card", run[start:end]))
            out += [run[last:start], "[REDACTED:CARD]"]
            last = end
        return "".join(out) + run[last:]
