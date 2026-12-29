# Author: Animesh Kumar Dubey

"""Answer generation with sentence level citations, citation checking and refusals."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from .llm import ChatClient
from .retrieval import Hit
from .text import END_MARKS, sentences, tokenize

NOT_FOUND = "Not found in the documents."

SYSTEM_PROMPT = (
    "You answer questions about a set of documents using only the numbered sources you are "
    "given. Rules:\n"
    "1. Every sentence of your answer must end with the number of the source that supports "
    "it in square brackets, for example [1] or [2][3].\n"
    "2. Use only facts stated in the sources. Do not use outside knowledge.\n"
    "3. If the sources do not contain the answer, reply with exactly: "
    f"{NOT_FOUND}\n"
    "4. Keep the answer short: one to three sentences."
)

IdfFn = Callable[[str], float]
_BULLET = re.compile(r"^[-*]\s+")
_LIST_MARK = re.compile(r"^\s*(?:[-*•]|\d+[.)])\s+")


def build_user_prompt(question: str, sources: list[Hit]) -> str:
    parts = ["Sources:"]
    for n, hit in enumerate(sources, start=1):
        parts.append(f"[{n}] {hit.chunk.title}, page {hit.chunk.page}\n{hit.chunk.text}")
    parts.append(f"Question: {question}\nAnswer:")
    return "\n\n".join(parts)


def coverage(query_terms: set[str], text_terms: set[str], idf: IdfFn) -> float:
    """Share of the query's idf weight whose terms appear in the text (0 to 1)."""
    total = sum(idf(t) for t in query_terms)
    if total <= 0:
        return 0.0
    return sum(idf(t) for t in query_terms & text_terms) / total


def support_score(question: str, hits: list[Hit], idf: IdfFn, top: int = 3) -> float:
    """How well the best of the top passages covers the question's terms.

    Terms that never occur in the corpus have the highest idf, so a question about
    something the documents never mention scores low even when common words match.
    """
    terms = set(tokenize(question))
    if not terms:
        return 0.0
    return max(
        (coverage(terms, set(tokenize(f"{h.chunk.title} {h.chunk.text}")), idf)
         for h in hits[:top]),
        default=0.0,
    )


class Answerer(Protocol):
    name: str

    def answer(self, question: str, sources: list[Hit], idf: IdfFn) -> str:
        """Return answer text with [n] citations, or NOT_FOUND."""
        ...


def _cite(sentence: str, numbers: list[int]) -> str:
    body = sentence.rstrip()
    punct = ""
    if body and body[-1] in END_MARKS:
        body, punct = body[:-1], body[-1]
    return f"{body} {''.join(f'[{n}]' for n in numbers)}{punct or '.'}"


class ExtractiveAnswerer:
    """Offline stand-in for an LLM, not a language model.

    It picks the sentences from the top passages that best cover the question's terms
    (idf weighted) and returns them verbatim, each followed by the number of its source.
    """

    name = "extractive-stand-in"

    def __init__(self, max_sources: int = 3, max_sentences: int = 2,
                 min_sentence_score: float = 0.4) -> None:
        self.max_sources = max_sources
        self.max_sentences = max_sentences
        self.min_sentence_score = min_sentence_score

    def answer(self, question: str, sources: list[Hit], idf: IdfFn) -> str:
        terms = set(tokenize(question))
        best: dict[str, tuple[float, int]] = {}
        for n, hit in enumerate(sources[: self.max_sources], start=1):
            lead_in = None  # "The warranty does not cover:" before a list
            for sentence in sentences(hit.chunk.text):
                if sentence.endswith(":"):
                    lead_in = sentence
                    continue
                shown = sentence
                if _BULLET.match(sentence):
                    sentence = _BULLET.sub("", sentence)
                    shown = sentence
                    if lead_in:  # keep the list's lead-in so "does not cover" is not lost
                        first = sentence[:1].lower() if sentence[1:2].islower() else sentence[:1]
                        shown = f"{lead_in} {first}{sentence[1:]}"
                else:
                    lead_in = None
                if len(sentence.split()) < 5 or sentence[-1] not in END_MARKS:
                    continue  # headings and fragments
                score = coverage(terms, set(tokenize(sentence)), idf) + 0.02 / n
                if shown not in best or score > best[shown][0]:
                    best[shown] = (score, n)
        ranked = sorted(best.items(), key=lambda kv: (-kv[1][0], kv[1][1]))
        if not ranked or ranked[0][1][0] < self.min_sentence_score:
            return NOT_FOUND
        top_score = ranked[0][1][0]
        picked = [
            (s, n) for s, (score, n) in ranked[: self.max_sentences]
            if score >= max(self.min_sentence_score, 0.75 * top_score)
        ]
        return " ".join(_cite(s, [n]) for s, n in picked)


class LLMAnswerer:
    """Builds the numbered-sources prompt and asks a chat model."""

    def __init__(self, client: ChatClient) -> None:
        self.client = client
        self.name = client.name

    def answer(self, question: str, sources: list[Hit], idf: IdfFn) -> str:
        return self.client.complete(SYSTEM_PROMPT, build_user_prompt(question, sources))


# Post-processing ---------------------------------------------------------------------------

_CITE_RE = re.compile(r"\[(\d+(?:\s*,\s*\d+)*)\]")
_TRAILING_CITES = re.compile(rf"([{END_MARKS}])((?:\s*\[\d+(?:\s*,\s*\d+)*\])+)")


@dataclass(frozen=True)
class AnswerSentence:
    text: str
    citations: list[int]
    valid: bool
    issue: str | None = None

    def to_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass(frozen=True)
class Citation:
    n: int
    doc_id: str
    title: str
    page: int
    chunk_id: int
    snippet: str

    def to_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass
class AnswerResult:
    question: str
    answer: str
    refused: bool
    reason: str | None
    support: float
    generator: str
    sentences: list[AnswerSentence] = field(default_factory=list)
    dropped: list[AnswerSentence] = field(default_factory=list)
    citations: list[Citation] = field(default_factory=list)
    sources: list[Hit] = field(default_factory=list)
    mode: str | None = None  # retrieval mode that found the sources

    def to_dict(self) -> dict:
        return {
            "question": self.question,
            "answer": self.answer,
            "refused": self.refused,
            "reason": self.reason,
            "support": round(self.support, 4),
            "generator": self.generator,
            "mode": self.mode,
            "sentences": [s.to_dict() for s in self.sentences],
            "dropped_sentences": [s.to_dict() for s in self.dropped],
            "citations": [c.to_dict() for c in self.citations],
            "sources": [
                {"n": n, **{k: v for k, v in h.to_dict().items() if k != "text"}}
                for n, h in enumerate(self.sources, start=1)
            ],
        }


def _answer_items(text: str) -> list[str]:
    """The lines of an answer, each without its list mark. A line that only continues the
    one before it (it starts in lower case, or with a citation) is joined to it: every item
    of a list has to cite for itself, also when no full stop ends it."""
    items: list[str] = []
    after_blank = True
    for line in text.splitlines():
        body = line.strip()
        if not body:
            after_blank = True
            continue
        first = re.search(r"[^\W_]", body)
        continues = body.startswith("[") or first is None or first.group(0).islower()
        if items and not after_blank and continues and not _LIST_MARK.match(body):
            items[-1] += f" {body}"
        else:
            items.append(_LIST_MARK.sub("", body))
        after_blank = False
    return items


def parse_answer(raw: str, n_sources: int) -> list[AnswerSentence]:
    """Split an answer into sentences and check each one's [n] citations."""
    # "Sentence. [1]" -> "Sentence [1]." so the citation stays with its sentence.
    text = _TRAILING_CITES.sub(lambda m: f"{m.group(2)}{m.group(1)}", raw.strip())
    parsed = []
    for sentence in (s for item in _answer_items(text)
                     for s in sentences(re.sub(r"\s+", " ", item))):
        numbers: list[int] = []
        for group in _CITE_RE.findall(sentence):
            for part in group.split(","):
                if int(part) not in numbers:
                    numbers.append(int(part))
        clean = re.sub(rf"\s+([{END_MARKS},;:])", r"\1", _CITE_RE.sub("", sentence)).strip()
        clean = re.sub(r"\s{2,}", " ", clean)
        if not re.search(r"[^\W_]", clean):
            continue
        unknown = [n for n in numbers if not 1 <= n <= n_sources]
        if not numbers:
            parsed.append(AnswerSentence(clean, [], False, "no citation"))
        elif unknown:
            parsed.append(AnswerSentence(clean, numbers, False,
                                         f"cites unknown source {', '.join(map(str, unknown))}"))
        else:
            parsed.append(AnswerSentence(clean, numbers, True))
    return parsed


def _snippet(hit: Hit, cited_by: list[str], limit: int = 300) -> str:
    """The sentence of the cited passage that overlaps most with the answer sentences."""
    answer_terms = set(tokenize(" ".join(cited_by)))
    candidates = sentences(hit.chunk.text) or [hit.chunk.text]
    best = max(candidates, key=lambda s: len(answer_terms & set(tokenize(s))))
    best = re.sub(r"^[-*]\s+", "", best)
    return best if len(best) <= limit else best[: limit - 3].rstrip() + "..."


def is_refusal(text: str) -> bool:
    cleaned = _CITE_RE.sub("", text).strip().lower()
    return cleaned.startswith(NOT_FOUND.lower().rstrip("."))


def refusal(question: str, reason: str, support: float, generator: str,
            sources: list[Hit]) -> AnswerResult:
    return AnswerResult(question, NOT_FOUND, True, reason, support, generator, sources=sources)


def postprocess(question: str, raw: str, sources: list[Hit], *, support: float,
                generator: str, policy: str = "drop") -> AnswerResult:
    """Validate citations, apply the drop or flag policy and map [n] to title and page."""
    if policy not in {"drop", "flag"}:
        raise ValueError("citation policy must be drop or flag")
    if is_refusal(raw):
        return refusal(question, "the generator found no support in the sources", support,
                       generator, sources)
    parsed = parse_answer(raw, len(sources))
    kept = [s for s in parsed if s.valid] if policy == "drop" else parsed
    dropped = [s for s in parsed if not s.valid] if policy == "drop" else []
    if not any(s.valid for s in kept):
        result = refusal(question, "no answer sentence had a valid citation", support,
                         generator, sources)
        result.dropped = parsed
        return result
    cited: dict[int, list[str]] = {}
    for s in kept:
        for n in s.citations:
            if 1 <= n <= len(sources):
                cited.setdefault(n, []).append(s.text)
    citations = [
        Citation(n, sources[n - 1].chunk.doc_id, sources[n - 1].chunk.title,
                 sources[n - 1].chunk.page, sources[n - 1].chunk.id,
                 _snippet(sources[n - 1], texts))
        for n, texts in sorted(cited.items())
    ]
    answer = " ".join(_cite(s.text, s.citations) if s.citations else s.text for s in kept)
    return AnswerResult(question, answer, False, None, support, generator, kept, dropped,
                        citations, sources)
