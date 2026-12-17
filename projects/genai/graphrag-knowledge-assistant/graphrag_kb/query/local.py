# Author: Animesh Kumar Dubey

"""Local search: from entities named in the question, along weighted graph paths.

1. Seeds: entities whose name or alias appears in the question (score 1.0), plus the
   nearest entities by embedding (score = 0.6 x cosine, above a floor).
2. Paths: every simple path of up to LOCAL_MAX_HOPS relations from a seed (the store
   enumerates them: Python in memory, a recursive CTE in Postgres).
3. Path score: seed score times, per hop, ``decay x weight/10 x (1 + 2 x relevance)``,
   where relevance says how much the relation's type words and evidence sentence share
   with the question; times a bonus when the path ends at the type of entity the
   question asks for ("Who" -> PERSON, "Which team" -> TEAM).
4. Context: the evidence chunks of the best paths first, then chunks with matching claims,
   then chunks that mention the seeds and the best entities, packed to a token budget.
"""

from __future__ import annotations

import math
import re
from collections import defaultdict
from dataclasses import dataclass, field

from ..models import RELATION_LEXICON, Chunk, Claim, Entity, Path, Relation
from ..store.base import GraphStore
from ..text import content_terms, idf, tokenize

HOP_DECAY = 0.7
TYPE_BONUS = 1.5
TYPE_PENALTY = 0.6
EMBEDDING_SEED_FACTOR = 0.6
EMBEDDING_SEED_FLOOR = 0.3

_EXPECTED = (
    (re.compile(r"^\s*who\b", re.I), "PERSON"),
    (re.compile(r"\b(?:which|what) teams?\b", re.I), "TEAM"),
    (re.compile(r"\b(?:which|what) vendors?\b", re.I), "VENDOR"),
    (re.compile(r"\b(?:which|what) services?\b", re.I), "SERVICE"),
    (re.compile(r"\b(?:which|what) projects?\b", re.I), "PROJECT"),
    (re.compile(r"\b(?:which|what) incidents?\b", re.I), "INCIDENT"),
    (re.compile(r"\b(?:which|what) (?:decisions?|adrs?)\b", re.I), "DECISION"),
)


def expected_type(question: str) -> str | None:
    for pattern, etype in _EXPECTED:
        if pattern.search(question):
            return etype
    return None


@dataclass(frozen=True)
class NameMatch:
    entity_id: str
    phrase: str
    start: int
    end: int


class NameIndex:
    """Entity names and aliases as whole-word phrases, longest match first."""

    def __init__(self, entities: list[Entity]) -> None:
        phrases: dict[str, set[str]] = defaultdict(set)
        for ent in entities:
            for name in [ent.name, *ent.aliases]:
                phrase = _phrase(name)
                if len(phrase) >= 3:
                    phrases[phrase].add(ent.entity_id)
        # an alias shared by two entities is ambiguous: drop it
        self.phrases = {p: next(iter(ids)) for p, ids in phrases.items() if len(ids) == 1}
        ordered = sorted(self.phrases, key=lambda p: (-len(p), p))
        self._patterns = [(p, re.compile(r"(?<![\w-])" + re.escape(p) + r"(?![\w-])")) for p in ordered]

    def find(self, question: str) -> list[NameMatch]:
        text = _phrase(question)
        taken: list[tuple[int, int]] = []
        matches: list[NameMatch] = []
        for phrase, pattern in self._patterns:
            for m in pattern.finditer(text):
                if any(m.start() < e and s < m.end() for s, e in taken):
                    continue
                taken.append((m.start(), m.end()))
                matches.append(NameMatch(self.phrases[phrase], phrase, m.start(), m.end()))
        matches.sort(key=lambda m: m.start)
        return matches


def _phrase(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\-.]", " ", text.lower()).replace(". ", " ")).strip(" .")


@dataclass
class ScoredPath:
    path: Path
    score: float
    relevance: list[float]

    @property
    def end(self) -> str:
        return self.path.entity_ids[-1]

    @property
    def relevant(self) -> bool:
        """Every hop shares something with the question."""
        return bool(self.relevance) and all(r > 0 for r in self.relevance)


@dataclass
class LocalPlan:
    seeds: dict[str, float]
    matched: list[NameMatch]
    paths: list[ScoredPath]
    selected: list[ScoredPath]
    entity_scores: dict[str, float]
    entities: dict[str, Entity]
    relations: dict[str, Relation]
    claims: list[Claim]
    chunk_ids: list[str] = field(default_factory=list)
    question_terms: list[str] = field(default_factory=list)


def relation_relevance(rel: Relation, terms: set[str], endpoint_terms: set[str]) -> float:
    lexicon = RELATION_LEXICON.get(rel.type, ())
    hits = {t for t in terms if any(t.startswith(stem) for stem in lexicon)}
    hits |= (set(tokenize(rel.description)) - endpoint_terms) & terms
    return min(1.0, len(hits) / 2)


def plan_local(
    question: str,
    store: GraphStore,
    name_index: NameIndex,
    question_vector: list[float],
    max_hops: int,
    max_selected: int = 3,
) -> LocalPlan:
    matches = name_index.find(question)
    seeds: dict[str, float] = {m.entity_id: 1.0 for m in matches}
    if not seeds:
        # embedding seeds only when the question names no known entity: a named entity
        # that has no matching relation must lead to a refusal, not to a look-alike
        for ent, score in store.search_entities(question_vector, 5):
            if score >= EMBEDDING_SEED_FLOOR:
                seeds[ent.entity_id] = round(EMBEDDING_SEED_FACTOR * score, 6)
    name_words = [w for m in matches for w in m.phrase.split()]
    terms = content_terms(question, drop=name_words)
    term_set = set(terms)
    wanted = expected_type(question)

    paths = store.enumerate_paths(sorted(seeds), max_hops) if seeds else []
    relation_ids = {rid for p in paths for rid in p.relation_ids}
    relations = store.get_relations(relation_ids)
    entity_ids = set(seeds) | {eid for p in paths for eid in p.entity_ids}
    entities = store.get_entities(entity_ids)
    name_terms = {eid: set(tokenize(e.name + " " + " ".join(e.aliases))) for eid, e in entities.items()}

    relevance_cache: dict[str, float] = {}
    scored: list[ScoredPath] = []
    for path in paths:
        score = seeds.get(path.entity_ids[0], 0.0)
        rels = []
        for rid in path.relation_ids:
            rel = relations[rid]
            if rid not in relevance_cache:
                ends = name_terms.get(rel.source_id, set()) | name_terms.get(rel.target_id, set())
                relevance_cache[rid] = relation_relevance(rel, term_set, ends)
            r = relevance_cache[rid]
            rels.append(r)
            score *= HOP_DECAY * (rel.weight / 10.0) * (1.0 + 2.0 * r)
        end = entities.get(path.entity_ids[-1])
        if wanted and end is not None:
            score *= TYPE_BONUS if end.type == wanted else TYPE_PENALTY
        scored.append(ScoredPath(path, round(score, 9), rels))
    scored.sort(key=lambda s: (-s.score, len(s.path.relation_ids), s.path.entity_ids, s.path.relation_ids))

    entity_scores: dict[str, float] = dict(seeds)
    for sp in scored:
        if sp.score > entity_scores.get(sp.end, 0.0):
            entity_scores[sp.end] = sp.score

    selected: list[ScoredPath] = []
    relevant = [sp for sp in scored if sp.relevant]
    if relevant:
        best = relevant[0].score
        ends: set[str] = set()
        for sp in relevant:
            if sp.score < 0.5 * best or len(selected) >= max_selected:
                break
            if sp.end in ends:
                continue
            ends.add(sp.end)
            selected.append(sp)

    focus = list(dict.fromkeys([*seeds, *(eid for sp in selected for eid in sp.path.entity_ids)]))
    claims = store.claims_for(focus)
    return LocalPlan(seeds, matches, scored, selected, entity_scores, entities, relations, claims, question_terms=terms)


def pack_chunks(
    plan: LocalPlan, store: GraphStore, question_vector: list[float], budget: int, df: dict[str, int], n_docs: int
) -> list[Chunk]:
    """Evidence chunks of the selected paths, then chunks with claims that match the
    question, then chunks mentioning the seeds and best entities ranked by entity score
    and similarity; stop at the token budget."""
    ordered: list[str] = []
    for sp in plan.selected:
        for rid in sp.path.relation_ids:
            ordered.extend(plan.relations[rid].chunk_ids[:1])
    terms = set(plan.question_terms)
    weight = {t: idf(df.get(t, 0), n_docs) for t in terms}
    claim_rank = sorted(
        plan.claims, key=lambda c: (-sum(weight[t] for t in terms & set(tokenize(c.description))), c.chunk_id)
    )
    ordered.extend(c.chunk_id for c in claim_rank if terms & set(tokenize(c.description)))
    top_entities = sorted(plan.entity_scores.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
    mentions = store.chunk_ids_for_entities([eid for eid, _ in top_entities])
    candidates: dict[str, float] = {}
    for eid, escore in top_entities:
        for cid in mentions.get(eid, []):
            candidates[cid] = max(candidates.get(cid, 0.0), escore)
    chunks = store.get_chunks(list(dict.fromkeys(ordered)) + list(candidates))
    similarity = {cid: _cos(question_vector, ch.embedding) for cid, ch in chunks.items()}
    ordered.extend(sorted(candidates, key=lambda c: (-(math.log1p(candidates[c]) + similarity.get(c, 0.0)), c)))

    packed: list[Chunk] = []
    used = 0
    for cid in dict.fromkeys(ordered):
        chunk = chunks.get(cid)
        if chunk is None:
            continue
        if used + chunk.tokens > budget and packed:
            continue
        packed.append(chunk)
        used += chunk.tokens
    plan.chunk_ids = [c.chunk_id for c in packed]
    return packed


def _cos(a: list[float], b: list[float] | None) -> float:
    if not b:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na = math.sqrt(sum(x * x for x in a)) or 1.0
    nb = math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)


def graph_context(plan: LocalPlan) -> str:
    """The graph part of the local search prompt: entities, path relations and claims."""
    lines = ["Entities:"]
    for eid in list(dict.fromkeys([*plan.seeds, *(e for sp in plan.selected for e in sp.path.entity_ids)]))[:12]:
        ent = plan.entities.get(eid)
        if ent:
            lines.append(f"- {ent.name} ({ent.type}): {ent.description}")
    lines.append("Relations on the best paths:")
    for sp in plan.selected:
        for rid in sp.path.relation_ids:
            rel = plan.relations[rid]
            lines.append(f"- {plan.entities[rel.source_id].name} {rel.type} {plan.entities[rel.target_id].name}")
    if plan.claims:
        lines.append("Claims:")
        lines += [f"- {c.type}: {c.description}" for c in plan.claims[:10]]
    return "\n".join(lines)
