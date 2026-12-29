# Answer generators: the extractive stand-in used offline, a deliberately degraded stand-in for
# the evaluation gate, and the LLM generator with a cite-or-refuse prompt and a validated JSON
# output schema.
#
# Author: Animesh Kumar Dubey

"""Generators turn retrieved chunks into answer sentences, each with citation markers.

None of the stand-ins is a language model. ``ExtractiveGenerator`` copies the one or two
sentences of the top chunks that best cover the question's terms, verbatim, and cites the chunk
each came from. ``MisattributingGenerator`` copies the same sentences but cites the top ranked
chunk for all of them, a failure mode real models show (citation drift); it exists so the
evaluation can show what the citation checker catches and the gate can fail on purpose.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field

from pydantic import BaseModel, Field, field_validator

from .citations import MARKER, AnswerSentence, format_marker
from .llm import ChatModel, LLMError
from .retrieval import Hit
from .text import split_sentences, tokenize, unstorable

log = logging.getLogger("regrag.generate")


@dataclass
class Generated:
    sentences: list[AnswerSentence] = field(default_factory=list)
    refusal: str | None = None  # NO_EVIDENCE or UNSUPPORTED_ANSWER when the generator declines
    detail: str | None = None
    failed: bool = False  # the model could not be reached or its reply was unusable: never cached


class ExtractiveGenerator:
    name = "extractive-stand-in"

    def __init__(self, max_sentences: int = 2, second_ratio: float = 0.5) -> None:
        self.max_sentences = max_sentences
        self.second_ratio = second_ratio

    def _candidates(self, question: str, hits: list[Hit], idf: Callable[[str], float]):
        q_terms = list(dict.fromkeys(tokenize(question)))
        weights = {t: idf(t) for t in q_terms}
        total = sum(weights.values()) or 1.0
        out = []
        for hit in hits:
            for pos, sentence in enumerate(split_sentences(hit.chunk.text)):
                terms = set(tokenize(sentence))
                covered = {t for t in q_terms if t in terms}
                score = sum(weights[t] for t in covered) / total
                out.append((score, hit.rank, pos, sentence, hit, covered))
        return out

    def select(self, question: str, hits: list[Hit], idf: Callable[[str], float]):
        cands = self._candidates(question, hits, idf)
        if not cands:
            return []
        cands.sort(key=lambda c: (-c[0], c[1], c[2]))
        best = cands[0]
        if best[0] <= 0:
            return []
        chosen = [best]
        seen = {best[3]}
        covered = set(best[5])
        for c in cands[1:]:
            if len(chosen) >= self.max_sentences or c[0] < self.second_ratio * best[0]:
                break
            # a second sentence must add a question term the first did not cover
            if c[3] in seen or not (c[5] - covered):
                continue
            chosen.append(c)
            seen.add(c[3])
            covered |= c[5]
        chosen.sort(key=lambda c: (c[1], c[2]))
        return chosen

    def cite(self, picked, hits: list[Hit]) -> list[AnswerSentence]:
        return [AnswerSentence(text=c[3], markers=[(c[4].chunk.doc_id, c[4].chunk.section)]) for c in picked]

    def generate(self, question: str, hits: list[Hit], idf: Callable[[str], float]) -> Generated:
        picked = self.select(question, hits, idf)
        if not picked:
            return Generated(refusal="NO_EVIDENCE", detail="no sentence in the top chunks covers the question")
        return Generated(sentences=self.cite(picked, hits))


class MisattributingGenerator(ExtractiveGenerator):
    """Degraded stand-in: every sentence cites the top ranked chunk, wherever it came from."""

    name = "misattributing-stand-in"

    def cite(self, picked, hits: list[Hit]) -> list[AnswerSentence]:
        top = hits[0].chunk
        return [AnswerSentence(text=c[3], markers=[(top.doc_id, top.section)]) for c in picked]


SYSTEM_PROMPT = """You answer questions about the internal policies of Northwind Payments Ltd using ONLY the
sources given to you. Rules:
1. Every sentence of your answer must be supported by the sources and must cite at least one source by
   its marker, exactly as written, for example [kyc-cdd-policy \u00a73.2].
2. Do not use outside knowledge, do not guess and do not give legal advice or a decision on a specific case.
3. If the sources do not contain the answer, refuse.
Reply with one JSON object and nothing else, in this schema:
{"refused": false, "sentences": [{"text": "...", "citations": ["[doc_id \u00a7section]"]}]}
or, when you cannot answer from the sources:
{"refused": true, "sentences": []}"""


class ModelSentence(BaseModel):
    text: str = Field(min_length=1, max_length=1200)
    citations: list[str] = Field(min_length=1, max_length=6)

    @field_validator("text")
    @classmethod
    def storable(cls, v: str) -> str:
        problem = unstorable(v)
        if problem:
            raise ValueError(f"the text holds {problem}")
        return v

    @field_validator("citations")
    @classmethod
    def markers_only(cls, v: list[str]) -> list[str]:
        for c in v:
            if not MARKER.fullmatch(c.strip()):
                raise ValueError(f"not a citation marker: {c[:40]!r}")
        return v


class ModelAnswer(BaseModel):
    refused: bool
    sentences: list[ModelSentence] = Field(default_factory=list, max_length=12)


def build_user_prompt(question: str, hits: list[Hit]) -> str:
    parts = ["Sources:"]
    for h in hits:
        c = h.chunk
        parts.append(f"{format_marker(c.doc_id, c.section)} {c.title}, version {c.version}, "
                     f"section {c.section} {c.heading}:\n{c.text}")
    parts.append(f"Question: {question}")
    return "\n\n".join(parts)


# anything in brackets with a section sign is a citation; only ``citations`` may carry them
_INLINE_CITATION = re.compile(r"\s*\[[^\[\]]*\u00a7[^\[\]]*\]")
_FENCE = re.compile(r"^```(?:json)?\s*|\s*```$", re.MULTILINE)


def parse_model_answer(raw: str) -> ModelAnswer:
    text = _FENCE.sub("", raw.strip())
    data = json.loads(text)
    return ModelAnswer.model_validate(data)


class LLMGenerator:
    def __init__(self, model: ChatModel) -> None:
        self.model = model
        self.name = model.name

    def generate(self, question: str, hits: list[Hit], idf: Callable[[str], float]) -> Generated:
        try:
            raw = self.model.complete(SYSTEM_PROMPT, build_user_prompt(question, hits))
        except LLMError as exc:
            log.warning("model call failed", extra={"fields": {"error": str(exc), "generator": self.name}})
            return Generated(refusal="UNSUPPORTED_ANSWER", detail="model call failed", failed=True)
        try:
            parsed = parse_model_answer(raw)
        except (ValueError, RecursionError) as exc:  # pydantic's ValidationError is a ValueError
            # malformed output is never shown: it becomes a refusal
            log.warning("malformed model output", extra={"fields": {"error": type(exc).__name__,
                                                                    "generator": self.name}})
            return Generated(refusal="UNSUPPORTED_ANSWER", detail="malformed model output", failed=True)
        if parsed.refused or not parsed.sentences:
            return Generated(refusal="NO_EVIDENCE", detail="the model found no answer in the sources")
        sentences = []
        for s in parsed.sentences:
            markers = []
            for c in s.citations:
                m = MARKER.fullmatch(c.strip())
                markers.append((m.group(1), m.group(2)))
            # a model may put several sentences into one item: each is checked on its own, so an
            # invented one cannot pass on the words of its neighbour
            for text in split_sentences(_INLINE_CITATION.sub("", s.text)):
                sentences.append(AnswerSentence(text=text, markers=list(markers)))
        if not sentences:  # only citation markers, no text
            return Generated(refusal="UNSUPPORTED_ANSWER", detail="malformed model output", failed=True)
        return Generated(sentences=sentences)


def build_generator(settings):
    from .llm import AnthropicChat, OpenAIChat

    if settings.generator == "anthropic":
        return LLMGenerator(AnthropicChat(settings.anthropic_api_key, settings.anthropic_model,
                                          settings.anthropic_base_url, settings.http_timeout))
    if settings.generator == "openai":
        return LLMGenerator(OpenAIChat(settings.openai_api_key, settings.openai_model,
                                       settings.openai_base_url, settings.http_timeout))
    if settings.generator == "misattributing":
        return MisattributingGenerator()
    return ExtractiveGenerator()
