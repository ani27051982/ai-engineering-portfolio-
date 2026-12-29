# Author: Animesh Kumar Dubey

"""Tokenisation, a light stemmer, token estimates and hashing shared by retrieval, the
stand-in generator and the caches, so every part agrees on what a term is."""

from __future__ import annotations

import hashlib
import re

STOPWORDS = frozenset(
    """
    a about above after again all am an and any are as at be been before being below between both but by
    can could did do does doing down during each few for from further had has have having here how i if
    in into is it its itself just me more my no nor not of off on once only or other our out over own same
    should so some such than that the their them then there these they this those through to too under
    until up very was we were what when where which while who whom why will with would you your please
    show give list tell find me us get display want need see
    """.split()
)

# identifiers like order_items split into order and item; numbers and years stay whole
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_WORD_RE = re.compile(r"\w+|[^\w\s]")


def stem(word: str) -> str:
    """A light suffix stripper (plural, -ing, -ed), not a full stemmer."""
    if len(word) <= 3 or not word.isalpha():
        return word
    if word.endswith("ies") and len(word) > 4:
        return word[:-3] + "y"
    if word.endswith("ing") and len(word) > 5:
        return word[:-3]
    if word.endswith("ed") and len(word) > 4:
        return word[:-2]
    if word.endswith("s") and not word.endswith(("ss", "us", "is")):
        return word[:-1]
    return word


def tokenize(text: str, *, keep_stopwords: bool = False) -> list[str]:
    tokens = _TOKEN_RE.findall(text.lower().replace("_", " "))
    if not keep_stopwords:
        tokens = [t for t in tokens if t not in STOPWORDS]
    return [stem(t) for t in tokens]


def estimate_tokens(text: str) -> int:
    """Approximate model tokens: words and punctuation marks, plus a third for sub-words."""
    return int(len(_WORD_RE.findall(text)) * 1.3) + 1


def normalize_question(text: str) -> str:
    return " ".join(text.lower().split())


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def is_storable(text: str) -> bool:
    """False for text that PostgreSQL and UTF-8 cannot hold: a NUL, or half of a surrogate pair."""
    return "\x00" not in text and not any("\ud800" <= c <= "\udfff" for c in text)


def storable(text: str) -> str:
    """The same text with what cannot be stored replaced by U+FFFD."""
    if is_storable(text):
        return text
    return "".join("\ufffd" if c == "\x00" or "\ud800" <= c <= "\udfff" else c for c in text)
