# Text utilities shared by ingestion, retrieval, the citation checker and the evaluation:
# tokenizer, light stemmer, stopwords, sentence splitter and question normalisation.
#
# Author: Animesh Kumar Dubey

"""Tokenizer and sentence splitter.

The rules are deliberately small and fully specified in ``data/SPEC.md`` so that the Java
implementation of this project can reproduce the same terms (and therefore the same BM25
scores and stand-in embeddings) on the same corpus.
"""

from __future__ import annotations

import re

STOPWORDS = frozenset(
    """a an and are as at be been but by can could did do does for from had has have how i if in into is it
    its may me might must my no not of on or our shall should so such than that the their them then there
    these they this those to was we were what when where which who whom why will with would you your
    about after before any all also each other per within without""".split()
)

# Generic words of a question ("how long", "how often", "what happens") that never carry the
# subject. The evidence gate ignores them: without this, "How long are complaint files kept?"
# would count "long" (in no chunk, so with the largest idf) as missing evidence. Retrieval and
# the stand-in embedder still see them. Stemmed forms.
QUESTION_WORDS = frozenset(
    """long often quickly soon many much happen take place make get given need used held put look most
    once time frame back""".split()
)

_TOKEN = re.compile(r"[a-z0-9]+")
# A sentence ends at . ! or ? followed by whitespace and an upper case letter or a digit.
# The corpus avoids abbreviations with full stops, so this simple rule is exact on it.
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9])")
_SPACES = re.compile(r"\s+")


def stem(token: str) -> str:
    """Strip a plural ending: policies -> policy, days -> day (business, status, analysis stay)."""
    if len(token) > 4 and token.endswith("ies"):
        return token[:-3] + "y"
    if len(token) > 3 and token.endswith("s") and not token.endswith(("ss", "us", "is")):
        return token[:-1]
    return token


def tokenize(text: str) -> list[str]:
    """Lower case, split on anything that is not a-z or 0-9, drop stopwords, stem plurals."""
    return [stem(t) for t in _TOKEN.findall(text.lower()) if t not in STOPWORDS]


def raw_words(text: str) -> list[str]:
    """Lower cased alphanumeric words with stopwords kept (used for n-gram features)."""
    return _TOKEN.findall(text.lower())


def split_sentences(text: str) -> list[str]:
    """Split a block of text into sentences. Markdown list items count as sentences of their own."""
    out: list[str] = []
    for paragraph in re.split(r"\n\s*\n", text.strip()):
        items: list[str] = []
        current: list[str] = []
        for line in paragraph.splitlines():
            line = line.strip()
            if not line:
                continue
            if line.startswith(("- ", "* ")):
                if current:
                    items.append(" ".join(current))
                current = [line[2:].strip()]
            else:
                current.append(line)
        if current:
            items.append(" ".join(current))
        for item in items:
            for sentence in _SENTENCE_END.split(_SPACES.sub(" ", item).strip()):
                if sentence:
                    out.append(sentence)
    return out


def unstorable(text: str) -> str | None:
    """Why the text cannot be stored or encoded: a NUL character (PostgreSQL refuses it) or half
    of a surrogate pair (not valid UTF-8). None when the text is fine."""
    if "\x00" in text:
        return "a NUL character"
    if any("\ud800" <= ch <= "\udfff" for ch in text):
        return "half of a surrogate pair"
    return None


def normalise_question(question: str) -> str:
    """Case and whitespace folded form, used for cache keys and audit dedup."""
    return _SPACES.sub(" ", question.strip().lower())


def word_count(text: str) -> int:
    return len(text.split())
