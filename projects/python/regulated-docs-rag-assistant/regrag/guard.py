# Pre-retrieval guards: personal data detection and redaction, requests for professional advice
# on a specific case, and an out-of-scope check against a lexicon of regulated payments terms.
#
# Author: Animesh Kumar Dubey

"""Question guards that run before retrieval.

They are rules, not a model, and they are tuned on this project's own golden set, so their
precision on other questions is unknown; the README says so. Order matters: personal data is
checked first, because a question that contains a card number must not be retrieved on,
cached, logged or echoed in any form.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from .text import stem, tokenize

# What may stand between the groups of a number: white space (the no-break space too), dashes,
# dots and slashes. data/SPEC.md defines these rules; the Java build follows the same text.
_DASH = "\\-\u2010-\u2015"
_DIGIT_RUN = re.compile(rf"[0-9]+(?:[\s./{_DASH}]+[0-9]+)*")
_DIGITS = re.compile(r"[0-9]+")
_SEP = rf"[\s{_DASH}]?"
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
# not \b: to Python an accented letter or "_" is part of a word, and would hide the number beside it
_START, _END = r"(?<![A-Za-z0-9])", r"(?![A-Za-z0-9])"
_NINO = re.compile(rf"{_START}[A-Za-z]{{2}}{_SEP}[0-9]{{2}}{_SEP}[0-9]{{2}}{_SEP}[0-9]{{2}}{_SEP}[A-Da-d]{_END}")
_IBAN = re.compile(rf"{_START}[A-Za-z]{{2}}[0-9]{{2}}(?:{_SEP}[A-Za-z0-9]{{4}}){{2,7}}"
                   rf"(?:{_SEP}[A-Za-z0-9]{{1,3}})?{_END}")
_IBAN_GROUP = re.compile(r"[A-Za-z0-9]+")
_PHONE = re.compile(
    rf"(?<![A-Za-z0-9_+])(?:\+|00)[0-9(][0-9\s(){_DASH}.]{{7,17}}[0-9](?![A-Za-z0-9_])"
    rf"|(?<![A-Za-z0-9_+])\(?0[0-9]{{2,4}}\)?[\s{_DASH}.]?[0-9]{{3,4}}[\s{_DASH}.]?[0-9]{{3,4}}(?![A-Za-z0-9_])")


def luhn_valid(digits: str) -> bool:
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def iban_valid(raw: str) -> bool:
    s = "".join(_IBAN_GROUP.findall(raw)).upper()
    if not 15 <= len(s) <= 34:
        return False
    rearranged = s[4:] + s[:4]
    number = "".join(str(int(c, 36)) for c in rearranged)
    return int(number) % 97 == 1


def _iban_spans(text: str) -> list[tuple[int, int]]:
    """Where the text holds an IBAN. The pattern can take in the words after the number, so
    trailing groups are dropped one at a time until the check digits fit."""
    spans, pos = [], 0
    while (m := _IBAN.search(text, pos)) is not None:
        pos = m.start() + 4
        for end in reversed([g.end() for g in _IBAN_GROUP.finditer(text, m.start(), m.end())]):
            if iban_valid(text[m.start():end]):
                spans.append((m.start(), end))
                pos = end
                break
    return spans


def _phone_spans(text: str) -> list[tuple[int, int]]:
    """Phone numbers of 10 to 15 digits. Digit groups after the number can be part of the match;
    they are dropped one at a time, so that they do not hide it."""
    spans = []
    for m in _PHONE.finditer(text):
        groups = [(g.end(), len(g.group())) for g in _DIGITS.finditer(text, m.start(), m.end())]
        while sum(n for _, n in groups) > 15:
            groups.pop()
        if sum(n for _, n in groups) >= 10:
            spans.append((m.start(), groups[-1][0]))
    return spans


def _card_spans(run: str) -> list[tuple[int, int]]:
    """Where a run of digit groups holds a card number. Every run of whole groups with 13 to 19
    digits is tested, so an expiry date or a reference beside the number does not hide it; parts
    of one group are not, because a window inside a long number often passes Luhn by chance."""
    groups = [(m.start(), m.end(), m.group()) for m in _DIGITS.finditer(run)]
    spans: list[tuple[int, int]] = []
    last = -1  # the last group that belongs to a hit
    for i, (start, _, first) in enumerate(groups):
        if first[0] not in "23456":
            continue
        digits, hit = "", -1
        for j in range(i, len(groups)):
            digits += groups[j][2]
            if len(digits) > 19:
                break
            if len(digits) >= 13 and luhn_valid(digits):
                hit = j
        if hit < 0:
            continue
        if spans and i <= last + 1:
            start = spans.pop()[0]  # touching or overlapping hits: one mark
        last = max(last, hit)
        spans.append((start, groups[last][1]))
    return spans


@dataclass(frozen=True)
class PiiFinding:
    kinds: tuple[str, ...]
    redacted: str

    @property
    def found(self) -> bool:
        return bool(self.kinds)


def detect_pii(text: str) -> PiiFinding:
    """Find personal data and return the kinds found and a redacted copy of the text."""
    kinds: list[str] = []
    out = text

    def cut(label: str, spans: list[tuple[int, int]]) -> None:
        nonlocal out
        if spans and label not in kinds:
            kinds.append(label)
        for start, end in reversed(spans):
            out = f"{out[:start]}[REDACTED:{label}]{out[end:]}"

    cut("EMAIL", [m.span() for m in _EMAIL.finditer(out)])
    cut("IBAN", _iban_spans(out))
    cut("CARD_NUMBER", [(m.start() + s, m.start() + e) for m in _DIGIT_RUN.finditer(out)
                        for s, e in _card_spans(m.group())])
    cut("NATIONAL_ID", [m.span() for m in _NINO.finditer(out)])
    cut("PHONE", _phone_spans(out))
    return PiiFinding(tuple(kinds), out)


# A decision on a specific case, or legal advice, is for a qualified person, not for a
# retrieval system quoting policy text.
_ADVICE = [
    re.compile(p, re.IGNORECASE)
    for p in (
        r"\bshould (?:i|we)\b",
        r"\bwhat should (?:i|we)\b",
        r"\bis (?:it|this|that) (?:legal|lawful|illegal)\b",
        r"\blegal(?:ly)? advi[cs]e\b",
        r"\b(?:can|could|will) (?:i|we) (?:sue|be sued|be fined|go to prison)\b",
        r"\b(?:am i|are we) (?:liable|in breach)\b",
        r"\bmy (?:merchant |business )?(?:customer|client|merchant)\b",
        r"\b(?:approve|reject|decline) (?:their|his|her|this|the customer's) (?:refund|claim|application|case)\b",
        r"\benforceable\b",
    )
]


def asks_for_advice(question: str) -> bool:
    return any(p.search(question) for p in _ADVICE)


# Stemmed with the project's tokenizer rules; a question with none of these terms is not about
# the regulated payments domain the corpus covers.
_DOMAIN = """account aml anti approval approve assurance audit authorisation authority backup bank
beneficial board breach business card cardholder cdd chargeback client committee complaint compliance
contract credit customer cyber data deadline debit deletion delete dispute diligence document edd erase
escalation evidence exit firm fraud fraudster fund funds governance identity incident investigation kyc
laundering ledger legal liability merchant monitoring money northwind notification notify officer
ombudsman onboarding outsourcing outsource owner payment pep personal policy politically politician
privacy procedure record redress refund regulator regulatory report reporting retention retain retained
review risk sanction scheme screening security severity standard supervisory suspicious transaction
transfer vendor verification verify vulnerable wealth contactless savings interest cryptocurrency custody
staff employee hold chargebacks recording vulnerability outsourced verified reported deleted approved
screened monitored disputed refunded""".split()
DOMAIN_TERMS = frozenset(stem(t) for t in _DOMAIN)


def in_scope(question: str) -> bool:
    return any(t in DOMAIN_TERMS for t in tokenize(question))
