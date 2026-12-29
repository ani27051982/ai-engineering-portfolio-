# Author: Animesh Kumar Dubey

"""The query engine: naive vector RAG, local search, global search and the router.

Every mode ends the same way: a support gate (refuse before generating when the
evidence does not cover the question), generation by a model or by an extractive
stand-in that writes the same ``sentence [n]`` format, and the citation check. Answers
list the chunks they cite and, for local search, the entity path that was followed.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from ..chunking import chunk_body
from ..config import Settings
from ..embeddings import Embedder
from ..llm.base import ChatModel, UsageMeter, forget
from ..models import Chunk, IndexStats
from ..prompts import load_prompt, quote_data
from ..reports import relation_sentence
from ..store.base import GraphStore
from ..text import content_terms, count_tokens, first_sentence, idf, split_sentences, support, tokenize
from .citations import REFUSAL, check_citations, drop_unsupported, grounded
from .global_search import (
    MapPoint,
    choose_level,
    global_terms,
    map_llm,
    map_prompt_tokens,
    map_standin,
    reduce_points,
)
from .local import LocalPlan, NameIndex, graph_context, pack_chunks, plan_local
from .router import Route, route

logger = logging.getLogger(__name__)

MODES = ("naive", "local", "global")


@dataclass
class Citation:
    n: int
    chunk_id: str
    doc_id: str
    title: str
    section: str
    snippet: str
    grounded: bool


@dataclass
class QueryResult:
    question: str
    mode: str
    routed_by: str
    route_reason: str
    answer: str
    refused: bool
    reason: str | None
    support: float
    citations: list[Citation] = field(default_factory=list)
    entity_path: list[dict[str, str]] = field(default_factory=list)
    path_relations: list[dict[str, str]] = field(default_factory=list)
    seeds: list[str] = field(default_factory=list)
    communities: list[str] = field(default_factory=list)
    dropped_sentences: list[dict[str, Any]] = field(default_factory=list)
    context_chunks: int = 0
    prompt_tokens_estimate: int = 0
    answer_tokens: int = 0
    llm_usage: dict[str, float | int] = field(default_factory=dict)
    latency_ms: float = 0.0
    graph_revision: int = 0
    generator: str = ""
    context: list[Chunk] = field(default_factory=list, repr=False)  # for the evaluation, not part of the API

    def to_dict(self) -> dict[str, Any]:
        return {k: v for k, v in asdict(replace(self, context=[])).items() if k != "context"}


@dataclass
class _Draft:
    """What a mode hands to the shared finishing steps."""

    context: list[Chunk]
    support_terms: list[str]
    core_evidence: str
    standin_sentences: list[tuple[str, int]]  # (sentence, source number)
    prompt: str
    prompt_version: str
    prompt_tokens: int
    extra: dict[str, Any] = field(default_factory=dict)


class QueryEngine:
    def __init__(
        self,
        store: GraphStore,
        embedder: Embedder,
        settings: Settings,
        chat_model: ChatModel | None = None,
        meter: UsageMeter | None = None,
    ) -> None:
        self.store = store
        self.embedder = embedder
        self.settings = settings
        self.model = chat_model
        self.meter = meter or UsageMeter()
        # what an answer depends on besides the graph and the question (answer cache key)
        prompts = [load_prompt(name).version for name in ("answer", "global_map", "global_reduce", "route")]
        limits = {
            k: getattr(settings, k)
            for k in (
                "router_use_llm",
                "naive_top_k",
                "local_max_hops",
                "local_token_budget",
                "global_token_budget",
                "global_community_level",
                "global_max_points",
                "min_support",
            )
        }
        self.answered_with = f"{self.generator}|{embedder.name}|{prompts}|{limits}"
        self._names: tuple[int, NameIndex] | None = None
        self._lock = threading.Lock()

    @property
    def generator(self) -> str:
        return self.model.name if self.model else "extractive-stand-in"

    def name_index(self) -> NameIndex:
        revision = self.store.graph_revision()
        with self._lock:
            if self._names is None or self._names[0] != revision:
                self._names = (revision, NameIndex(self.store.entities()))
            return self._names[1]

    def route(self, question: str) -> Route:
        return route(question, self.name_index(), self.model, self.settings.router_use_llm)

    # ------------------------------------------------------------------ entry point

    def query(self, question: str, mode: str = "auto") -> QueryResult:
        question = " ".join(question.split())
        if not question:
            raise ValueError("question is empty")
        started = time.perf_counter()
        with self.meter.scope() as meter:
            if mode == "auto":
                chosen = self.route(question)
            elif mode in MODES:
                chosen = Route(mode, "explicit", "mode given by the caller")
            else:
                raise ValueError(f"mode must be auto, naive, local or global, got {mode!r}")
            vector = self.embedder.embed([question])[0]
            draft, extra, stats, revision = self._draft(question, chosen.mode, vector)
            result = self._finish(question, chosen, draft, stats)
            for key, value in extra.items():
                setattr(result, key, value)
            result.llm_usage = meter.snapshot()
        result.latency_ms = round((time.perf_counter() - started) * 1000, 2)
        result.graph_revision = revision
        return result

    def _draft(self, question: str, mode: str, vector: list[float]) -> tuple[_Draft, dict[str, Any], IndexStats, int]:
        """The evidence of one graph revision. It takes several reads, so when the graph is
        replaced in between, start again rather than mix two graphs."""
        for last in (False, False, True):
            revision = self.store.graph_revision()
            stats = self.store.index_stats()
            try:
                if mode == "naive":
                    draft, extra = self._naive(question, vector, stats), {}
                elif mode == "local":
                    draft, extra = self._local(question, vector, stats)
                else:
                    draft, extra = self._global(question, stats)
            except KeyError:  # an entity or relation of the old graph is gone
                if last or self.store.graph_revision() == revision:
                    raise
                continue
            if last or self.store.graph_revision() == revision:
                break
        return draft, extra, stats, revision

    # ------------------------------------------------------------------ modes

    def _naive(self, question: str, vector: list[float], stats: IndexStats) -> _Draft:
        hits = self.store.search_chunks(vector, self.settings.naive_top_k)
        context = [chunk for chunk, _ in hits]
        terms = content_terms(question)
        core = " ".join(c.text for c in context[:3])
        candidates = [(s, n) for n, c in enumerate(context[:3], 1) for s in split_sentences(chunk_body(c))]
        sentences = greedy_cover(candidates, terms, stats, max_sentences=2)
        prompt, version = self._answer_prompt(question, context, "")
        return _Draft(context, terms, core, sentences, prompt, version, count_tokens(prompt))

    def _local(self, question: str, vector: list[float], stats: IndexStats) -> tuple[_Draft, dict[str, Any]]:
        plan = plan_local(question, self.store, self.name_index(), vector, self.settings.local_max_hops)
        context = pack_chunks(plan, self.store, vector, self.settings.local_token_budget, stats.df, stats.n_chunks)
        number = {c.chunk_id: n for n, c in enumerate(context, 1)}
        per_path: list[list[tuple[str, int]]] = []
        for sp in plan.selected:
            items = []
            for rid in sp.path.relation_ids:
                rel = plan.relations[rid]
                cid = next((c for c in rel.chunk_ids if c in number), None)
                if cid:
                    names = plan.entities[rel.source_id].name, plan.entities[rel.target_id].name
                    items.append((relation_sentence(rel, *names), number[cid]))
            per_path.append(items)
        path_sentences = list(dict.fromkeys(s for items in per_path for s in items))
        covered = set(tokenize(" ".join(s for s, _ in path_sentences)))
        remaining = [t for t in plan.question_terms if t not in covered]
        candidates = [(c.description, number[c.chunk_id]) for c in plan.claims if c.chunk_id in number]
        candidates += [(s, n) for n, c in enumerate(context[:3], 1) for s in split_sentences(chunk_body(c))]
        if not plan.question_terms:
            # "What does X do?": every content word is a name, so describe the named entity
            remaining = content_terms(question)
            candidates = _description_candidates(plan, context) + candidates
        extra = greedy_cover(candidates, remaining, stats, max_sentences=2)
        best_path = per_path[0] if per_path else []
        ordered = best_path + extra + path_sentences
        sentences = list(dict.fromkeys(ordered))[:6]
        typed = [
            f"{plan.entities[e].name} {plan.entities[e].type.lower()}"
            for sp in plan.selected
            for e in sp.path.entity_ids
        ]
        core = " ".join(
            typed + [s for s, _ in sentences] + [c.description for c in plan.claims] + [c.text for c in context[:3]]
        )
        terms = content_terms(question)
        prompt, version = self._answer_prompt(question, context, graph_context(plan))
        draft = _Draft(context, terms, core, sentences, prompt, version, count_tokens(prompt))
        return draft, _local_extras(plan)

    def _global(self, question: str, stats: IndexStats) -> tuple[_Draft, dict[str, Any]]:
        reports = self.store.reports()
        level = choose_level(reports, self.settings.global_community_level)
        reports = [r for r in reports if r.level == level]
        if self.model is not None:
            points = map_llm(question, reports, self.model)
        else:
            points = map_standin(question, reports, stats.df, stats.n_chunks)
        chosen = reduce_points(points, self.settings.global_max_points, self.settings.global_token_budget)
        chunk_ids = list(dict.fromkeys(cid for p in chosen for cid in p.chunk_ids))
        chunks = self.store.get_chunks(chunk_ids)
        context = [chunks[cid] for cid in chunk_ids if cid in chunks]
        number = {c.chunk_id: n for n, c in enumerate(context, 1)}
        sentences = []
        for point in chosen:
            n = next((number[cid] for cid in point.chunk_ids if cid in number), None)
            if n:
                sentences.append((point.description, n))
        reduce_t = load_prompt("global_reduce")
        points_text = "\n".join(
            f"- ({p.score}) {p.description} [{', '.join(str(number[c]) for c in p.chunk_ids if c in number)}]"
            for p in chosen
        )
        prompt = reduce_t.render(
            points=quote_data(points_text) or "(none)", sources=_sources(context), question=question
        )
        tokens = count_tokens(prompt) + map_prompt_tokens(question, reports)
        draft = _Draft(
            context,
            global_terms(question),
            " ".join(p.description for p in chosen),
            sentences,
            prompt,
            reduce_t.version,
            tokens,
        )
        return draft, {"communities": sorted({p.community_id for p in chosen})}

    # ------------------------------------------------------------------ shared

    def _answer_prompt(self, question: str, context: list[Chunk], graph: str) -> tuple[str, str]:
        prompt_t = load_prompt("answer")
        return prompt_t.render(
            graph_context=quote_data(graph) or "(none)", sources=_sources(context), question=question
        ), prompt_t.version

    def _finish(self, question: str, chosen: Route, draft: _Draft, stats: IndexStats) -> QueryResult:
        score = round(support(draft.support_terms, draft.core_evidence, stats.df, stats.n_chunks), 4)
        result = QueryResult(
            question=question,
            mode=chosen.mode,
            routed_by=chosen.routed_by,
            route_reason=chosen.reason,
            answer=REFUSAL,
            refused=True,
            reason=None,
            support=score,
            context_chunks=len(draft.context),
            context=draft.context,
            prompt_tokens_estimate=draft.prompt_tokens,
            generator=self.generator,
        )
        if not draft.context:
            result.reason = "no context was retrieved"
            return result
        if score < self.settings.min_support:
            result.reason = f"support {score:.3f} is below MIN_SUPPORT {self.settings.min_support}"
            return result
        missing = missing_identifiers(question, draft.core_evidence)
        if missing:
            result.reason = f"{', '.join(missing)} does not appear in the retrieved evidence"
            return result
        if chosen.mode != "local":
            absent = missing_names(question, draft.core_evidence)
            if absent:
                result.reason = f"{', '.join(absent)} does not appear in the retrieved evidence"
                return result
        if self.model is not None:
            response = self.model.complete(draft.prompt, prompt_version=draft.prompt_version, max_tokens=1000)
            text = response.text
        else:
            text = " ".join(f"{s} [{n}]" for s, n in draft.standin_sentences) or REFUSAL
        kept, dropped = check_citations(text, set(range(1, len(draft.context) + 1)))
        if self.model is not None:
            kept, unsupported = drop_unsupported(kept, {n: c.text for n, c in enumerate(draft.context, 1)})
            dropped += unsupported
            if not kept:
                forget(self.model, draft.prompt, draft.prompt_version)
        result.dropped_sentences = [asdict(d) for d in dropped]
        if not kept:
            result.reason = "the answer had no sentence with a valid citation"
            return result
        result.answer = " ".join(f"{s.text} " + "".join(f"[{n}]" for n in s.citations) for s in kept)
        result.refused = False
        result.answer_tokens = count_tokens(result.answer)
        used = sorted({n for s in kept for n in s.citations})
        for n in used:
            chunk = draft.context[n - 1]
            sentence_text = " ".join(s.text for s in kept if n in s.citations)
            result.citations.append(
                Citation(
                    n,
                    chunk.chunk_id,
                    chunk.doc_id,
                    _title(chunk),
                    chunk.section,
                    chunk_body(chunk)[:240],
                    grounded(sentence_text, chunk.text),
                )
            )
        return result


_IDENTIFIER = re.compile(r"\b[A-Za-z]{2,10}-\d{2,}\b")


def missing_identifiers(question: str, evidence: str) -> list[str]:
    """Identifiers such as INC-3001 or ADR-014 must match exactly: a question about an
    incident number that the evidence does not contain is refused, however well its
    other words match."""
    present = {m.upper() for m in _IDENTIFIER.findall(evidence)}
    return [m for m in dict.fromkeys(i.upper() for i in _IDENTIFIER.findall(question)) if m not in present]


_NAME_TOKEN = re.compile(r"[A-Z][A-Za-z0-9]*")


def missing_names(question: str, evidence: str) -> list[str]:
    """Multi-word proper names in the question (for example "Platform Reliability") that
    the evidence does not contain. Local search resolves names against the entity index
    and aliases, so this guard is for naive and global answers, where shared words alone
    can otherwise carry the support score."""
    words = re.findall(r"[A-Za-z0-9][A-Za-z0-9'-]*", question)
    runs: list[list[str]] = []
    current: list[str] = []
    for i, word in enumerate(words):
        if i > 0 and _NAME_TOKEN.fullmatch(word) and not _IDENTIFIER.fullmatch(word):
            current.append(word)
            continue
        if len(current) >= 2:
            runs.append(current)
        current = []
    if len(current) >= 2:
        runs.append(current)
    haystack = " ".join(evidence.lower().split())
    names = [" ".join(run) for run in runs]
    return [n for n in dict.fromkeys(names) if n.lower() not in haystack]


def greedy_cover(
    candidates: list[tuple[str, int]],
    terms: list[str],
    stats: IndexStats,
    max_sentences: int = 2,
    min_gain: float = 0.15,
) -> list[tuple[str, int]]:
    """Pick sentences that cover the most idf weight of the question's terms not yet
    covered; the extractive stand-in's way of choosing what to say."""
    weights = {t: idf(stats.df.get(t, 0), stats.n_chunks) for t in terms}
    total = sum(weights.values()) or 1.0
    covered: set[str] = set()
    chosen: list[tuple[str, int]] = []
    seen: set[str] = set()
    sets = [(s, n, set(tokenize(s))) for s, n in candidates]
    while len(chosen) < max_sentences:
        best = None
        best_gain = 0.0
        for s, n, toks in sets:
            if s in seen:
                continue
            gain = sum(weights[t] for t in (toks & set(weights)) - covered)
            if gain > best_gain + 1e-12:
                best, best_gain = (s, n, toks), gain
        if best is None or best_gain / total < min_gain:
            break
        s, n, toks = best
        chosen.append((s, n))
        seen.add(s)
        covered |= toks
    return chosen


def _description_candidates(plan: LocalPlan, context: list[Chunk]) -> list[tuple[str, int]]:
    out = []
    for match in plan.matched:
        ent = plan.entities.get(match.entity_id)
        first = first_sentence(ent.description) if ent else ""
        if not first:
            continue
        for n, chunk in enumerate(context, 1):
            if first in chunk.text:
                out.append((first, n))
                break
    return out


def _sources(context: list[Chunk]) -> str:
    return quote_data("\n\n".join(f"[{n}] {c.text}" for n, c in enumerate(context, 1))) or "(none)"


def _title(chunk: Chunk) -> str:
    return chunk.text.split("\n", 1)[0].split(" / ", 1)[0]


def _local_extras(plan: LocalPlan) -> dict[str, Any]:
    names = plan.entities
    extras: dict[str, Any] = {"seeds": [names[e].name for e in plan.seeds if e in names][:8]}
    if plan.selected:
        best = plan.selected[0].path
        extras["entity_path"] = [{"id": e, "name": names[e].name, "type": names[e].type} for e in best.entity_ids]
        rels = []
        for sp in plan.selected:
            for rid in sp.path.relation_ids:
                rel = plan.relations[rid]
                item = {"source": names[rel.source_id].name, "type": rel.type, "target": names[rel.target_id].name}
                if item not in rels:
                    rels.append(item)
        extras["path_relations"] = rels
    else:
        extras["entity_path"] = [
            {"id": e, "name": names[e].name, "type": names[e].type}
            for e, s in plan.seeds.items()
            if s >= 1.0 and e in names
        ]
    return extras


def points_summary(points: list[MapPoint]) -> list[dict[str, Any]]:
    return [asdict(p) for p in points]
