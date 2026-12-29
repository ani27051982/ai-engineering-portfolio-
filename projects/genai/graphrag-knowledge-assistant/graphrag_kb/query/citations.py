# Author: Animesh Kumar Dubey

"""Citation checking for every answer, whoever wrote it.

An answer is split into sentences; each sentence must end with one or more ``[n]``
markers that name a numbered source the answerer was given. A sentence with no marker,
or with a number outside the sources, is dropped. If nothing valid remains the answer
becomes a refusal. The same check runs on the stand-in's output and on a model's. A model's
sentence is also dropped when it shares no term at all with the sources it cites.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from ..text import split_sentences, tokenize

REFUSAL = "Not found in the documents."

_MARKER = re.compile(r"\[(\d+(?:\s*,\s*\d+)*)\]")


@dataclass
class CheckedSentence:
    text: str
    citations: list[int] = field(default_factory=list)
    valid: bool = True
    issue: str | None = None


def check_citations(answer: str, allowed: set[int]) -> tuple[list[CheckedSentence], list[CheckedSentence]]:
    """Returns (kept, dropped) sentences."""
    kept: list[CheckedSentence] = []
    dropped: list[CheckedSentence] = []
    text = answer.strip()
    if not text or text.strip('"') == REFUSAL:
        return kept, dropped
    for raw in _sentences(text):
        numbers = [int(n) for group in _MARKER.findall(raw) for n in group.split(",")]
        clean = _MARKER.sub("", raw)
        clean = re.sub(r"\s+([.,;:!?])", r"\1", re.sub(r"\s+", " ", clean)).strip()
        if not clean or clean in {".", REFUSAL}:
            continue
        if not numbers:
            dropped.append(CheckedSentence(clean, [], False, "no citation"))
            continue
        unknown = [n for n in numbers if n not in allowed]
        if unknown:
            dropped.append(CheckedSentence(clean, numbers, False, f"cites unknown source {unknown}"))
            continue
        kept.append(CheckedSentence(clean, list(dict.fromkeys(numbers))))
    return kept, dropped


def drop_unsupported(
    kept: list[CheckedSentence], sources: dict[int, str]
) -> tuple[list[CheckedSentence], list[CheckedSentence]]:
    """Returns (kept, dropped): a sentence without a single term of a source it cites is made up
    or follows an instruction hidden in a document."""
    good: list[CheckedSentence] = []
    dropped: list[CheckedSentence] = []
    for sentence in kept:
        terms = set(tokenize(sentence.text))
        if terms & set(tokenize(" ".join(sources[n] for n in sentence.citations))):
            good.append(sentence)
        else:
            dropped.append(CheckedSentence(sentence.text, sentence.citations, False, "not in the cited source"))
    return good, dropped


def _sentences(text: str) -> list[str]:
    # "Sentence. [1]" belongs to the sentence before the marker
    text = re.sub(r"([.!?])\s+((?:\[\d+(?:\s*,\s*\d+)*\]\s*)+)", r" \2\1 ", text)
    lines = [line.strip(" -*\t") for line in text.splitlines() if line.strip()]
    out: list[str] = []
    for line in lines:
        out.extend(split_sentences(line))
    return out


def grounded(sentence: str, source_text: str, threshold: float = 0.5) -> bool:
    """True when at least ``threshold`` of the sentence's terms occur in the source."""
    terms = set(tokenize(sentence))
    if not terms:
        return False
    present = set(tokenize(source_text))
    return len(terms & present) / len(terms) >= threshold
