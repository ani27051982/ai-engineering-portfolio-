# Author: Animesh Kumar Dubey

"""Domain records and the validated schemas for model output.

The pydantic models with ``extra="forbid"`` are the contract for anything a language
model returns: entity, relation and claim types must come from the allowed lists below,
relations must connect entities named in the same output, and a report must only cite
chunks it was given. Output that fails validation never reaches the graph.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

ENTITY_TYPES = ("TEAM", "PERSON", "SERVICE", "VENDOR", "PROJECT", "INCIDENT", "DECISION", "TECHNOLOGY")
RELATION_TYPES = (
    "LEADS",
    "MEMBER_OF",
    "OWNS",
    "DEPENDS_ON",
    "USES_VENDOR",
    "RUNS_ON",
    "AFFECTED",
    "CAUSED_BY",
    "COMMANDED",
    "SPONSORS",
    "WORKS_ON",
    "CHANGES",
    "MIGRATES_TO",
    "APPLIES_TO",
    "APPROVED",
    "PART_OF",
    "SUPERSEDES",
    "PROMPTED_BY",
    "CONTRACT_OWNER",
)
CLAIM_TYPES = (
    "RISK",
    "ROOT_CAUSE",
    "ACTION_ITEM",
    "DECISION",
    "CONSEQUENCE",
    "GOAL",
    "STATUS",
    "TERM",
    "METRIC",
    "CONTEXT",
)

EntityType = Literal["TEAM", "PERSON", "SERVICE", "VENDOR", "PROJECT", "INCIDENT", "DECISION", "TECHNOLOGY"]
RelationType = Literal[
    "LEADS",
    "MEMBER_OF",
    "OWNS",
    "DEPENDS_ON",
    "USES_VENDOR",
    "RUNS_ON",
    "AFFECTED",
    "CAUSED_BY",
    "COMMANDED",
    "SPONSORS",
    "WORKS_ON",
    "CHANGES",
    "MIGRATES_TO",
    "APPLIES_TO",
    "APPROVED",
    "PART_OF",
    "SUPERSEDES",
    "PROMPTED_BY",
    "CONTRACT_OWNER",
]
ClaimType = Literal[
    "RISK", "ROOT_CAUSE", "ACTION_ITEM", "DECISION", "CONSEQUENCE", "GOAL", "STATUS", "TERM", "METRIC", "CONTEXT"
]

# Words that signal a relation type in a question; used to weight graph paths.
RELATION_LEXICON: dict[str, tuple[str, ...]] = {
    "LEADS": ("lead", "head", "manag", "runs"),
    "MEMBER_OF": ("member", "belong", "join", "team"),
    "OWNS": ("own", "responsib", "maintain"),
    "DEPENDS_ON": ("depend", "reli", "call", "upstream"),
    "USES_VENDOR": ("vendor", "provider", "supplier", "use"),
    "RUNS_ON": ("run", "technology", "built", "platform"),
    "AFFECTED": ("affect", "impact", "degrad", "incident", "outag"),
    "CAUSED_BY": ("caus", "cause", "root", "blame", "outag"),
    "COMMANDED": ("command", "incident", "respond", "handl"),
    "SPONSORS": ("sponsor", "champion"),
    "WORKS_ON": ("work", "build", "deliver"),
    "CHANGES": ("chang", "modif", "touch", "project"),
    "MIGRATES_TO": ("migrat", "move", "adopt"),
    "APPLIES_TO": ("appli", "apply", "govern", "decision"),
    "APPROVED": ("approv", "sign", "decid"),
    "PART_OF": ("part", "belong", "project"),
    "SUPERSEDES": ("supersed", "replac"),
    "PROMPTED_BY": ("prompt", "trigger", "follow"),
    "CONTRACT_OWNER": ("contract", "owner", "own"),
}


def _clean(value: str) -> str:
    return " ".join(value.split())


class ExtractedEntity(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=120)
    type: EntityType
    description: str = Field(default="", max_length=1000)
    aliases: list[str] = Field(default_factory=list, max_length=10)

    @field_validator("name")
    @classmethod
    def _strip(cls, value: str) -> str:
        value = _clean(value)
        if not value:
            raise ValueError("empty entity name")
        return value


class ExtractedRelation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str = Field(min_length=1, max_length=120)
    target: str = Field(min_length=1, max_length=120)
    type: RelationType
    description: str = Field(default="", max_length=1000)
    weight: float = Field(default=5.0, ge=1.0, le=10.0)


class ExtractedClaim(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject: str = Field(min_length=1, max_length=120)
    type: ClaimType
    description: str = Field(min_length=1, max_length=1000)


class ExtractionOutput(BaseModel):
    """What the extraction prompt must return for one chunk."""

    model_config = ConfigDict(extra="forbid")

    entities: list[ExtractedEntity] = Field(default_factory=list, max_length=60)
    relations: list[ExtractedRelation] = Field(default_factory=list, max_length=80)
    claims: list[ExtractedClaim] = Field(default_factory=list, max_length=40)

    @model_validator(mode="after")
    def _endpoints_are_entities(self) -> ExtractionOutput:
        names = {e.name.lower() for e in self.entities}
        for alias_list in (e.aliases for e in self.entities):
            names.update(a.lower() for a in alias_list)
        for rel in self.relations:
            for end in (rel.source, rel.target):
                if end.lower() not in names:
                    raise ValueError(f"relation endpoint {end!r} is not a listed entity")
        for claim in self.claims:
            if claim.subject.lower() not in names:
                raise ValueError(f"claim subject {claim.subject!r} is not a listed entity")
        return self


class ReportFinding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1, max_length=300)
    explanation: str = Field(min_length=1, max_length=1500)
    chunk_ids: list[str] = Field(default_factory=list, max_length=10)


class ReportOutput(BaseModel):
    """What the community report prompt must return."""

    model_config = ConfigDict(extra="forbid")

    title: str = Field(min_length=1, max_length=200)
    summary: str = Field(min_length=1, max_length=2000)
    rating: float = Field(ge=0.0, le=10.0)
    findings: list[ReportFinding] = Field(default_factory=list, max_length=20)


class MapPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str = Field(min_length=1, max_length=1000)
    score: int = Field(ge=0, le=100)
    chunk_ids: list[str] = Field(default_factory=list, max_length=10)


class MapOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    points: list[MapPoint] = Field(default_factory=list, max_length=10)


class RouteOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["naive", "local", "global"]
    reason: str = Field(default="", max_length=300)


# ----------------------------------------------------------------------------- records


@dataclass
class Document:
    doc_id: str
    title: str
    doc_type: str
    entity: str | None
    content: str
    content_hash: str
    source: str = ""
    indexed_hash: str | None = None


@dataclass
class Chunk:
    chunk_id: str
    doc_id: str
    ordinal: int
    section: str
    text: str
    tokens: int
    embedding: list[float] | None = None
    embedder: str | None = None  # the name of the embedder that made ``embedding``


@dataclass
class ChunkExtraction:
    """The validated extraction of one chunk, kept so the graph can be rebuilt without
    calling the model again."""

    chunk_id: str
    doc_id: str
    extractor: str
    prompt_version: str
    output: ExtractionOutput
    prompt_tokens: int = 0
    completion_tokens: int = 0
    status: str = "ok"  # ok | skipped
    error: str | None = None


@dataclass
class Entity:
    entity_id: str
    name: str
    type: str
    description: str
    aliases: list[str] = field(default_factory=list)
    degree: int = 0
    embedding: list[float] | None = None


@dataclass
class Relation:
    relation_id: str
    source_id: str
    target_id: str
    type: str
    description: str
    weight: float
    chunk_ids: list[str] = field(default_factory=list)


@dataclass
class Mention:
    entity_id: str
    chunk_id: str
    doc_id: str


@dataclass
class Claim:
    claim_id: str
    entity_id: str
    type: str
    description: str
    chunk_id: str
    doc_id: str


@dataclass
class Community:
    community_id: str
    level: int
    parent_id: str | None
    entity_ids: list[str]
    membership_hash: str


@dataclass
class Finding:
    summary: str
    explanation: str
    chunk_ids: list[str]


@dataclass
class CommunityReport:
    community_id: str
    level: int
    title: str
    summary: str
    rating: float
    findings: list[Finding]
    generator: str
    input_hash: str
    embedding: list[float] | None = None

    def text(self) -> str:
        parts = [self.title, self.summary] + [f"{f.summary}: {f.explanation}" for f in self.findings]
        return "\n".join(parts)


@dataclass
class ExtractionRun:
    run_id: str
    mode: str  # full | incremental | document
    extractor: str
    prompt_version: str
    docs_seen: int = 0
    docs_extracted: int = 0
    docs_deleted: int = 0
    chunks_extracted: int = 0
    chunks_skipped: int = 0
    llm_calls: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cost_usd: float = 0.0
    reports_generated: int = 0
    reports_reused: int = 0
    started_at: str = ""
    finished_at: str = ""
    status: str = "running"  # running | succeeded | partial | failed
    graph_revision: int = 0
    failures: list[str] = field(default_factory=list)  # "doc_id: error" of documents that stay pending


@dataclass
class Path:
    """A walk through the graph from a seed entity; relation_ids[i] joins
    entity_ids[i] and entity_ids[i + 1] (in either direction)."""

    entity_ids: tuple[str, ...]
    relation_ids: tuple[str, ...]


@dataclass(frozen=True)
class IndexState:
    """How far the graph and the communities are behind the stored documents.

    ``index_revision`` counts changes to the stored chunks (a document indexed or deleted)
    and is written in the same transaction as the change; ``graph_index_revision`` is its
    value when the last graph rebuild started. The embedder names say who made the stored
    entity and report vectors (None: not known). ``unrecorded_chunks``: a replica of the previous
    version wrote chunks during a rolling update; it does not count ``index_revision``."""

    index_revision: int = 0
    graph_index_revision: int = 0
    graph_revision: int = 0
    community_revision: int = 0
    entity_embedder: str | None = None
    report_embedder: str | None = None
    unrecorded_chunks: bool = False

    @property
    def graph_stale(self) -> bool:
        return self.graph_index_revision < self.index_revision or self.unrecorded_chunks

    @property
    def communities_stale(self) -> bool:
        return self.community_revision < self.graph_revision


@dataclass
class IndexStats:
    """Document frequencies over chunks, stored with the graph for the support gate."""

    n_chunks: int = 0
    df: dict[str, int] = field(default_factory=dict)
