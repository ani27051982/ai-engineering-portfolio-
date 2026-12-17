# Author: Animesh Kumar Dubey

"""Tokenisation, a light stemmer, sentence splitting, token counting and term support.

These helpers are shared by chunking, the stand-in components and the support gate,
so every part of the pipeline agrees on what a "term" is.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Iterable, Mapping

STOPWORDS = frozenset(
    """
    a about above after again against all am an and any are as at be because been before being below
    between both but by can could did do does doing down during each few for from further had has have
    having he her here hers herself him himself his how i if in into is it its itself just me more most
    my myself no nor not of off on once only or other our ours ourselves out over own same she should so
    some such than that the their theirs them themselves then there these they this those through to too
    under until up very was we were what when where which while who whom whose why will with would you
    your yours yourself yourselves also may must per many much get gets use used using within without
    whether
    """.split()
)

# Words that frame a thematic question but carry no content of their own. Removed from
# the question before scoring community findings in global search.
FRAMING_WORDS = frozenset(
    """
    main key major overall across recurring recur common summarise summarize summary theme themes trend
    trends organisation organization whole various general list describe
    """.split()
)

# Tokens keep inner hyphens and dots so that "INC-2041", "ADR-014", "99.95" and
# "auto-renews" stay single terms.
_TOKEN_RE = re.compile(r"[a-z0-9]+(?:[.\-][a-z0-9]+)*")
_COUNT_RE = re.compile(r"\w+|[^\w\s]")
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(])")


def stem(word: str) -> str:
    """A light suffix stripper (plural, -ing, -ed, final -e), not a full stemmer."""
    if len(word) <= 3 or not word.isalpha():
        return word
    if word.endswith("ies") and len(word) > 4:
        word = word[:-3] + "y"
    elif word.endswith("s") and not word.endswith(("ss", "us", "is")):
        word = word[:-1]
    if word.endswith("ing") and len(word) > 5:
        word = word[:-3]
    elif word.endswith("ed") and len(word) > 4:
        word = word[:-2]
    if word.endswith("e") and len(word) > 3:
        word = word[:-1]
    return word


def tokenize(text: str, *, keep_stopwords: bool = False) -> list[str]:
    """Lower case terms, stopwords removed, light stem applied."""
    tokens = _TOKEN_RE.findall(text.lower())
    if not keep_stopwords:
        tokens = [t for t in tokens if t not in STOPWORDS]
    return [stem(t) for t in tokens]


def content_terms(text: str, *, drop: Iterable[str] = ()) -> list[str]:
    """Distinct terms in first-seen order, without the stemmed forms of ``drop``."""
    dropped = {stem(w) for w in drop}
    seen: dict[str, None] = {}
    for term in tokenize(text):
        if term not in dropped:
            seen.setdefault(term, None)
    return list(seen)


def count_tokens(text: str) -> int:
    """Approximate token count (words plus punctuation marks).

    Used for budgets and for the stand-ins' accounting. Real adapters report the
    provider's own counts instead.
    """
    return len(_COUNT_RE.findall(text))


def split_sentences(text: str) -> list[str]:
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return []
    return [s.strip() for s in _SENTENCE_RE.split(text) if s.strip()]


def normalise_for_match(text: str) -> str:
    """Lower case, hyphens and punctuation to spaces; used for gold fact matching."""
    text = text.lower().replace("-", " ")
    text = re.sub(r"[^\w.%\s]", " ", text)
    text = re.sub(r"(?<!\d)\.|\.(?!\d)", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def contains_fact(answer: str, fact: str) -> bool:
    return normalise_for_match(fact) in normalise_for_match(answer)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def idf(df: int, n_docs: int) -> float:
    """Lucene style idf; a term never seen gets the largest value."""
    return math.log(1.0 + (n_docs - df + 0.5) / (df + 0.5))


def support(question_terms: list[str], evidence: str, df: Mapping[str, int], n_docs: int) -> float:
    """Share of the question's idf weight whose terms appear in the evidence (0 to 1).

    A question term that never occurs in the corpus carries the largest idf, so a
    question about something the documents never mention scores low even when its
    common words match.
    """
    if not question_terms:
        return 0.0
    present = set(tokenize(evidence))
    weights = {t: idf(df.get(t, 0), n_docs) for t in question_terms}
    total = sum(weights.values())
    if total <= 0:
        return 0.0
    return sum(w for t, w in weights.items() if t in present) / total
