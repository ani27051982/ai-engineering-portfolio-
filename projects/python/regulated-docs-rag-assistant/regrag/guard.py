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

_CARD = re.compile(r"(?<![\d])(?:\d[ -]?){12,18}\d(?![\d])")
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
_NINO = re.compile(r"\b[A-Za-z]{2}\s?\d{2}\s?\d{2}\s?\d{2}\s?[A-Da-d]\b")
_IBAN = re.compile(r"\b[A-Z]{2}\d{2}(?:\s?[A-Z0-9]{4}){2,7}(?:\s?[A-Z0-9]{1,3})?\b")
_PHONE = re.compile(r"(?<![\w+])(?:\+|00)\d[\d\s()-]{7,17}\d(?!\w)|(?<![\w+])0\d{2,4}[\s-]?\d{3,4}[\s-]?\d{3,4}(?!\w)")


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
    s = raw.replace(" ", "")
    if not 15 <= len(s) <= 34:
        return False
    rearranged = s[4:] + s[:4]
    number = "".join(str(int(c, 36)) for c in rearranged)
    return int(number) % 97 == 1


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

    def sub(pattern: re.Pattern[str], label: str, check=None) -> None:
        nonlocal out

        def repl(m: re.Match[str]) -> str:
            if check is not None and not check(m.group(0)):
                return m.group(0)
            if label not in kinds:
                kinds.append(label)
            return f"[REDACTED:{label}]"

        out = pattern.sub(repl, out)

    sub(_EMAIL, "EMAIL")
    sub(_IBAN, "IBAN", iban_valid)
    sub(_CARD, "CARD_NUMBER",
        lambda s: 13 <= len(re.sub(r"\D", "", s)) <= 19 and luhn_valid(re.sub(r"\D", "", s)))
    sub(_NINO, "NATIONAL_ID")
    sub(_PHONE, "PHONE", lambda s: 10 <= len(re.sub(r"\D", "", s)) <= 15)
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
