# Citation markers and the citation checker: every answer sentence must cite a retrieved chunk
# that supports it, judged by content word overlap; unsupported sentences are removed, and so
# are the markers of a kept sentence whose chunk was not retrieved or does not support it.
#
# Author: Animesh Kumar Dubey

"""Citation checking.

A sentence is supported by a cited chunk when at least ``threshold`` of the sentence's distinct
terms occur in the chunk. This is a lexical entailment heuristic, not a model: it accepts a
verbatim or lightly reworded quote and rejects a sentence that cites the wrong chunk, but it can
be fooled by a sentence that reuses the chunk's words to say something else.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .retrieval import Hit
from .text import split_sentences, tokenize

MARKER = re.compile(r"\[([a-z0-9][a-z0-9-]*)\s*\u00a7\s*(\d+(?:\.\d+)*)\]")


def format_marker(doc_id: str, section: str) -> str:
    return f"[{doc_id} \u00a7{section}]"


@dataclass
class AnswerSentence:
    text: str
    markers: list[tuple[str, str]]

    def render(self) -> str:
        body = self.text.rstrip()
        return body + " " + "".join(format_marker(d, s) for d, s in self.markers) if self.markers else body


@dataclass
class SentenceCheck:
    text: str
    markers: list[tuple[str, str]]
    supported: bool
    valid_chunks: list[str] = field(default_factory=list)
    supporting_chunks: list[str] = field(default_factory=list)
    supporting_markers: list[tuple[str, str]] = field(default_factory=list)
    best_overlap: float = 0.0
    issue: str | None = None  # no_citation, citation_not_retrieved, not_supported

    def as_dict(self) -> dict:
        return {"text": self.text, "markers": [format_marker(d, s) for d, s in self.markers],
                "supported": self.supported, "supporting_chunks": self.supporting_chunks,
                "overlap": round(self.best_overlap, 4), "issue": self.issue}


def overlap(sentence: str, chunk_text: str) -> float:
    terms = set(tokenize(sentence))
    if not terms:
        return 0.0
    return len(terms & set(tokenize(chunk_text))) / len(terms)


def check_sentences(sentences: list[AnswerSentence], hits: list[Hit], threshold: float = 0.6) -> list[SentenceCheck]:
    by_marker: dict[tuple[str, str], list[Hit]] = {}
    for h in hits:
        by_marker.setdefault((h.chunk.doc_id, h.chunk.section), []).append(h)
    out = []
    for s in sentences:
        if not s.markers:
            out.append(SentenceCheck(s.text, [], False, issue="no_citation"))
            continue
        valid, supporting, best = [], [], 0.0
        good_markers: list[tuple[str, str]] = []
        for m in s.markers:
            for h in by_marker.get(m, []):
                valid.append(h.chunk.chunk_id)
                ov = overlap(s.text, h.chunk.text)
                best = max(best, ov)
                if ov >= threshold:
                    supporting.append(h.chunk.chunk_id)
                    if m not in good_markers:
                        good_markers.append(m)
        if not valid:
            issue = "citation_not_retrieved"
        elif not supporting:
            issue = "not_supported"
        else:
            issue = None
        out.append(SentenceCheck(s.text, s.markers, bool(supporting), valid, supporting, good_markers, best, issue))
    return out


def best_quote(sentence: str, chunk_text: str) -> str:
    """The chunk sentence that shares most terms with the answer sentence."""
    sents = split_sentences(chunk_text) or [chunk_text]
    target = set(tokenize(sentence))
    return max(sents, key=lambda c: (len(target & set(tokenize(c))), -len(c)))
