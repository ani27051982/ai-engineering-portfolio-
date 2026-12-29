# Author: Animesh Kumar Dubey

"""Entity, relation and claim extraction for one chunk.

``LLMExtractor`` renders the versioned prompt, asks for strict JSON and validates it
against ``ExtractionOutput``. Invalid output is retried once with the validation error
appended (and removed from the reply cache); if the second reply is invalid too, the chunk is skipped and logged (its
extraction is stored with status "skipped" so the run report shows it).

``PatternExtractor`` is the offline stand-in. It is not a language model: it recognises
the sentence patterns the synthetic corpus is written in ("X leads the Y team", "The X
is owned by the Y team", a "Risks" section) with regular expressions, and produces the
same validated ``ExtractionOutput``. On free text it would find little; its purpose is
to make the rest of the pipeline (resolution, communities, search) runnable and testable
without an API key.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Protocol

from pydantic import BaseModel, ValidationError

from .chunking import chunk_body
from .llm.base import ChatModel, LLMReplyError, forget
from .models import (
    CLAIM_TYPES,
    ENTITY_TYPES,
    RELATION_TYPES,
    Chunk,
    ChunkExtraction,
    Document,
    ExtractedClaim,
    ExtractedEntity,
    ExtractedRelation,
    ExtractionOutput,
)
from .prompts import Prompt, load_prompt, quote_data
from .text import split_sentences, storable

logger = logging.getLogger(__name__)

DOC_TYPE_TO_ENTITY = {
    "team": "TEAM",
    "service": "SERVICE",
    "vendor": "VENDOR",
    "incident": "INCIDENT",
    "project": "PROJECT",
    "decision": "DECISION",
}


class Extractor(Protocol):
    name: str
    prompt_version: str

    def extract(self, chunk: Chunk, doc: Document) -> ChunkExtraction: ...


_JSON_OBJECT = re.compile(r"\{.*\}", re.DOTALL)


def parse_json_model[M: BaseModel](text: str, model: type[M]) -> M:
    """Parse a model reply into ``model``. Code fences and text around the outermost
    JSON object are tolerated; anything else raises ValueError or ValidationError."""
    candidate = text.strip()
    if candidate.startswith("```"):
        candidate = re.sub(r"^```(?:json)?\s*|\s*```$", "", candidate)
    match = _JSON_OBJECT.search(candidate)
    if not match:
        raise ValueError("no JSON object in the reply")
    data = json.loads(match.group(0))
    return model.model_validate(_storable(data))


def _storable(value: object) -> object:
    """Every string without the characters no store can hold (a reply may contain a NUL)."""
    if isinstance(value, str):
        return storable(value)
    if isinstance(value, list):
        return [_storable(v) for v in value]
    if isinstance(value, dict):
        return {k: _storable(v) for k, v in value.items()}
    return value


class LLMExtractor:
    def __init__(self, model: ChatModel, prompt: Prompt | None = None) -> None:
        self.model = model
        self.prompt = prompt or load_prompt("extract_graph")
        self.name = f"llm:{model.name}"
        self.prompt_version = self.prompt.version

    def render(self, chunk: Chunk, doc: Document) -> str:
        return self.prompt.render(
            entity_types=", ".join(ENTITY_TYPES),
            relation_types=", ".join(RELATION_TYPES),
            claim_types=", ".join(CLAIM_TYPES),
            doc_title=quote_data(doc.title),
            doc_type=quote_data(doc.doc_type),
            doc_entity=quote_data(doc.entity or "unknown"),
            section=quote_data(chunk.section or "introduction"),
            text=quote_data(chunk_body(chunk)),
        )

    def extract(self, chunk: Chunk, doc: Document) -> ChunkExtraction:
        prompt = self.render(chunk, doc)
        prompt_tokens = completion_tokens = 0
        error = ""
        for attempt in (1, 2):
            try:
                response = self.model.complete(
                    prompt, prompt_version=self.prompt_version, json_mode=True, max_tokens=4000
                )
                prompt_tokens += response.prompt_tokens
                completion_tokens += response.completion_tokens
                output = parse_json_model(response.text, ExtractionOutput)
                return ChunkExtraction(
                    chunk.chunk_id,
                    chunk.doc_id,
                    self.name,
                    self.prompt_version,
                    output,
                    prompt_tokens,
                    completion_tokens,
                )
            except (ValueError, ValidationError, LLMReplyError) as exc:
                forget(self.model, prompt, self.prompt_version)
                error = _short_error(exc)
                logger.warning("extraction of %s invalid (attempt %d): %s", chunk.chunk_id, attempt, error)
                prompt = (
                    f"{prompt}\n\nYour previous reply was rejected: {error}\n"
                    "Reply again with one valid JSON object that follows the rules."
                )
        logger.error("extraction of %s skipped after 2 invalid replies", chunk.chunk_id)
        return ChunkExtraction(
            chunk.chunk_id,
            chunk.doc_id,
            self.name,
            self.prompt_version,
            ExtractionOutput(),
            prompt_tokens,
            completion_tokens,
            status="skipped",
            error=error,
        )


def _short_error(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        first = exc.errors()[0]
        location = ".".join(str(p) for p in first.get("loc", ()))
        return f"{exc.error_count()} validation error(s); first at {location or 'root'}: {first.get('msg')}"
    return str(exc)[:300]


# ----------------------------------------------------------------------------- stand-in

_N = r"[A-Z][\w.\-]*(?:(?:\s(?:and|of)\s|\s)[A-Z0-9][\w.\-]*)*"


@dataclass(frozen=True)
class _Pattern:
    regex: re.Pattern[str]
    relation: str
    source_type: str
    target_type: str


def _p(pattern: str, relation: str, source_type: str, target_type: str) -> _Pattern:
    return _Pattern(re.compile(pattern.replace("{N}", _N)), relation, source_type, target_type)


# group "a" is the relation source and "b" its target
RELATION_PATTERNS = (
    _p(r"(?P<a>{N}) leads the (?P<b>{N}) team", "LEADS", "PERSON", "TEAM"),
    _p(r"The (?P<b>{N}) team is led by (?P<a>{N})", "LEADS", "PERSON", "TEAM"),
    _p(r"(?P<a>{N}) is a member of the (?P<b>{N}) team", "MEMBER_OF", "PERSON", "TEAM"),
    _p(r"(?:The )?(?P<b>{N}) is owned by the (?P<a>{N}) team", "OWNS", "TEAM", "SERVICE"),
    _p(r"(?:The )?(?P<a>{N}) depends on (?P<b>{N})", "DEPENDS_ON", "SERVICE", "SERVICE"),
    _p(r"(?:The )?(?P<a>{N}) uses (?P<b>{N}) for .+", "USES_VENDOR", "SERVICE", "VENDOR"),
    _p(r"(?:The )?(?P<a>{N}) runs on (?P<b>{N})", "RUNS_ON", "SERVICE", "TECHNOLOGY"),
    _p(r"(?P<a>{N}) affected (?:the )?(?P<b>{N})(?: service)? for .+", "AFFECTED", "INCIDENT", "SERVICE"),
    _p(r"(?P<a>{N}) was the incident commander for (?P<b>{N})", "COMMANDED", "PERSON", "INCIDENT"),
    _p(r"(?P<a>{N}) was caused by an outage at (?P<b>{N})", "CAUSED_BY", "INCIDENT", "VENDOR"),
    _p(r"(?P<a>{N}) sponsors (?P<b>{N})", "SPONSORS", "PERSON", "PROJECT"),
    _p(r"The (?P<a>{N}) team works on (?P<b>{N})", "WORKS_ON", "TEAM", "PROJECT"),
    _p(r"(?P<a>{N}) changes (?P<b>{N})", "CHANGES", "PROJECT", "SERVICE"),
    _p(r"(?P<a>{N}) migrates to (?P<b>{N})", "MIGRATES_TO", "PROJECT", "TECHNOLOGY"),
    _p(r"(?P<a>{N}) applies to (?P<b>{N})", "APPLIES_TO", "DECISION", "SERVICE"),
    _p(r"(?P<a>{N}) approved (?P<b>{N})", "APPROVED", "PERSON", "DECISION"),
    _p(r"(?P<a>{N}) is part of (?P<b>{N})", "PART_OF", "DECISION", "PROJECT"),
    _p(r"(?P<a>{N}) supersedes (?P<b>{N})", "SUPERSEDES", "DECISION", "DECISION"),
    _p(r"(?P<a>{N}) was prompted by (?P<b>{N})", "PROMPTED_BY", "DECISION", "INCIDENT"),
    _p(r"(?P<a>{N}) is the contract owner for (?P<b>{N})", "CONTRACT_OWNER", "PERSON", "VENDOR"),
)
ALIAS_PATTERN = re.compile(r"(?:The )?(?P<a>" + _N + r") \(also called (?P<alias>" + _N + r")\) .+")

SECTION_CLAIMS = {
    "risks": "RISK",
    "root cause": "ROOT_CAUSE",
    "follow-up actions": "ACTION_ITEM",
    "decision": "DECISION",
    "consequences": "CONSEQUENCE",
    "goals": "GOAL",
    "status": "STATUS",
    "terms": "TERM",
    "operations": "METRIC",
    "context": "CONTEXT",
}

PATTERN_WEIGHT = 8.0
_MAX_NAME = 120  # the limits of ExtractedEntity and of the descriptions
_MAX_DESCRIPTION = 1000


class PatternExtractor:
    """Offline stand-in for LLM extraction (see the module docstring)."""

    name = "pattern-stand-in"
    prompt_version = "pattern-stand-in.v1"

    def extract(self, chunk: Chunk, doc: Document) -> ChunkExtraction:
        entities: dict[str, ExtractedEntity] = {}
        relations: list[ExtractedRelation] = []
        claims: list[ExtractedClaim] = []
        subject_type = DOC_TYPE_TO_ENTITY.get(doc.doc_type)
        subject = doc.entity if subject_type and doc.entity and len(doc.entity) <= _MAX_NAME else None
        sentences = [s[:_MAX_DESCRIPTION] for s in split_sentences(chunk_body(chunk))]

        def add(name: str, etype: str, description: str = "", aliases: tuple[str, ...] = ()) -> None:
            key = name.lower()
            if key in entities:
                current = entities[key]
                merged = list(dict.fromkeys([*current.aliases, *aliases]))
                entities[key] = current.model_copy(
                    update={"aliases": merged, "description": current.description or description}
                )
            else:
                entities[key] = ExtractedEntity(name=name, type=etype, description=description, aliases=list(aliases))

        if subject and subject_type:
            intro = sentences[0] if chunk.section == "" and sentences else ""
            add(subject, subject_type, intro)

        for sentence in sentences:
            body = sentence.rstrip(".")
            alias = ALIAS_PATTERN.fullmatch(body)
            if alias and subject and alias.group("a") == subject and subject_type:
                add(subject, subject_type, sentence, (alias.group("alias"),))
            for pattern in RELATION_PATTERNS:
                match = pattern.regex.fullmatch(body)
                if not match:
                    continue
                source, target = match.group("a").strip(), match.group("b").strip()
                if max(len(source), len(target)) > _MAX_NAME:
                    continue
                # endpoints get no description here: an entity is described by its own
                # document's introduction, or (resolution's fallback) by a relation sentence
                add(source, pattern.source_type)
                add(target, pattern.target_type)
                relations.append(
                    ExtractedRelation(
                        source=source, target=target, type=pattern.relation, description=sentence, weight=PATTERN_WEIGHT
                    )
                )
                break
            if subject:
                claim_type = SECTION_CLAIMS.get(chunk.section.lower())
                if sentence.startswith("Status:"):
                    claim_type = "STATUS"
                if claim_type == "METRIC" and not re.search(r"\d", sentence):
                    claim_type = None
                if claim_type:
                    claims.append(ExtractedClaim(subject=subject, type=claim_type, description=sentence))

        output = ExtractionOutput(entities=list(entities.values()), relations=relations, claims=claims)
        return ChunkExtraction(chunk.chunk_id, chunk.doc_id, self.name, self.prompt_version, output)
