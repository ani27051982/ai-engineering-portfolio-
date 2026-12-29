# Author: Animesh Kumar Dubey

"""Entity resolution: merge the per-chunk extractions into one graph.

Surface forms of the same type are merged (union-find) when any of these holds:

1. their normalised names are equal ("the Payments team" and "Payments"),
2. their stemmed name tokens are equal ("Brightline Payment" and "Brightline Payments"),
3. one form is a declared alias of the other ("Ledger" for "Ledger API"), unless two
   different things declare the same alias,
4. one form's tokens are a strict subset of exactly one other form's tokens ("Whitlock"
   inside "Dana Whitlock"), or
5. the cosine similarity of their name embeddings reaches the threshold.

Two forms that carry different numbers ("INC-2041" and "INC-2058") are never merged,
whatever their similarity, because identifiers that differ by a digit are different things.
That holds for whole groups too: "Postgres" can join "Postgres 14" or "Postgres 16", but it
never joins the two with each other. The same goes for a "+" or "#" after a name ("C", "C++"
and "C#"). Entities of different types are never merged.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from .embeddings import Embedder, cosine
from .models import ChunkExtraction, Claim, Entity, Mention, Relation
from .text import stem

_LEADING = re.compile(r"^(?:the|a|an)\s+")
_TRAILING = re.compile(r"\s+(?:team|service|ltd|limited|inc|llc|gmbh|plc|corp|corporation)$")


def normalise_name(name: str) -> str:
    value = re.sub(r"(?<=\w)\++", lambda m: " plus " * len(m.group(0)), name.lower())
    value = re.sub(r"(?<=\w)#(?!\w)", " sharp ", value)
    value = re.sub(r"[^\w\s\-]", " ", value)
    value = re.sub(r"\s+", " ", value).strip()
    value = _LEADING.sub("", value)
    previous = None
    while previous != value:
        previous = value
        value = _TRAILING.sub("", value)
    return value or name.lower().strip()  # a name of punctuation only


def name_tokens(name: str) -> frozenset[str]:
    return frozenset(stem(t) for t in re.findall(r"[a-z0-9]+(?:-[a-z0-9]+)*", normalise_name(name)))


def _numbers(name: str) -> frozenset[str]:
    return frozenset(re.findall(r"\d+", name))


def _marks(name: str) -> tuple[str, ...]:
    """The "plus" and "sharp" that ``normalise_name`` made of "+" and "#"."""
    return tuple(w for w in name.split() if w in {"plus", "sharp"})


def entity_id(entity_type: str, name: str) -> str:
    digest = hashlib.sha1(f"{entity_type}|{normalise_name(name)}".encode()).hexdigest()
    return f"e_{digest[:12]}"


class _UnionFind:
    def __init__(self, items: list[str]) -> None:
        self.parent = {i: i for i in items}
        self.numbers = {i: _numbers(i) for i in items}  # per root: the numbers of its group

    def find(self, item: str) -> str:
        while self.parent[item] != item:
            self.parent[item] = self.parent[self.parent[item]]
            item = self.parent[item]
        return item

    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            # deterministic: the lexicographically smaller root wins
            if rb < ra:
                ra, rb = rb, ra
            self.parent[rb] = ra
            self.numbers[ra] = self.numbers[ra] or self.numbers[rb]

    def may_join(self, a: str, b: str) -> bool:
        """False when the two groups carry different numbers."""
        na, nb = self.numbers[self.find(a)], self.numbers[self.find(b)]
        return not na or not nb or na == nb


@dataclass
class _Form:
    key: str  # type|normalised name
    type: str
    surface: Counter[str] = field(default_factory=Counter)
    aliases: set[str] = field(default_factory=set)
    descriptions: list[str] = field(default_factory=list)


@dataclass
class ResolvedGraph:
    entities: list[Entity]
    relations: list[Relation]
    mentions: list[Mention]
    claims: list[Claim]
    merges: list[tuple[str, str, str]]  # (kept form, merged form, rule)


def resolve(
    extractions: list[ChunkExtraction], embedder: Embedder | None = None, similarity: float = 0.88
) -> ResolvedGraph:
    forms: dict[str, _Form] = {}
    for ext in extractions:
        for ent in ext.output.entities:
            key = f"{ent.type}|{normalise_name(ent.name)}"
            form = forms.setdefault(key, _Form(key=key, type=ent.type))
            form.surface[ent.name] += 1
            form.aliases.update(ent.aliases)
            if ent.description and ent.description not in form.descriptions:
                form.descriptions.append(ent.description)

    keys = sorted(forms)
    uf = _UnionFind(keys)
    merges: list[tuple[str, str, str]] = []

    def merge(a: str, b: str, rule: str) -> None:
        if uf.find(a) != uf.find(b):
            norm_a, norm_b = a.split("|", 1)[1], b.split("|", 1)[1]
            if not uf.may_join(a, b) or _marks(norm_a) != _marks(norm_b):
                return
            uf.union(a, b)
            merges.append((a, b, rule))

    by_type: dict[str, list[str]] = defaultdict(list)
    for key in keys:
        by_type[forms[key].type].append(key)

    for group in by_type.values():
        norm_of = {k: k.split("|", 1)[1] for k in group}
        index = {norm: k for k, norm in norm_of.items()}
        tokens = {k: name_tokens(norm_of[k]) for k in group}
        # rule 2: token equality
        for key in group:
            for other in group:
                if tokens[key] and other != key and tokens[other] == tokens[key]:
                    merge(key, other, "tokens")
        # rule 3: declared aliases, unless two different things declare the same one
        declared: dict[str, list[str]] = defaultdict(list)
        for key in group:
            for alias in {normalise_name(a) for a in forms[key].aliases}:
                if alias in index and index[alias] != key:
                    declared[alias].append(key)
        for alias in sorted(declared):
            if len({uf.find(key) for key in declared[alias]}) == 1:
                merge(declared[alias][0], index[alias], "alias")
        # rule 4: unique strict subset
        for key in group:
            if not tokens[key]:
                continue
            supersets = [o for o in group if o != key and tokens[key] < tokens[o]]
            if len(supersets) == 1:
                merge(supersets[0], key, "subset")
        # rule 5: embedding similarity of names
        if embedder is not None and len(group) > 1:
            names = [norm_of[k] for k in group]
            vectors = embedder.embed(names)
            for i in range(len(group)):
                for j in range(i + 1, len(group)):
                    if cosine(vectors[i], vectors[j]) >= similarity:
                        merge(group[i], group[j], "embedding")

    clusters: dict[str, list[str]] = defaultdict(list)
    for key in keys:
        clusters[uf.find(key)].append(key)

    form_to_entity: dict[str, str] = {}
    entities: dict[str, Entity] = {}
    for members in clusters.values():
        surface: Counter[str] = Counter()
        aliases: set[str] = set()
        descriptions: list[str] = []
        for key in members:
            surface.update(forms[key].surface)
            aliases |= forms[key].aliases
            descriptions += [d for d in forms[key].descriptions if d not in descriptions]
        # canonical: a name that is not declared as someone's alias, then the most frequent
        # surface form, then one without a leading article, the longest, alphabetical
        alias_norms = {normalise_name(a) for a in aliases}
        canonical = sorted(
            surface.items(),
            key=lambda kv: (
                normalise_name(kv[0]) in alias_norms and kv[0].lower() in {a.lower() for a in aliases},
                -kv[1],
                bool(_LEADING.match(kv[0].lower())),
                -len(kv[0]),
                kv[0],
            ),
        )[0][0]
        etype = forms[members[0]].type
        eid = entity_id(etype, canonical)
        all_aliases = sorted((aliases | set(surface)) - {canonical}, key=str.lower)
        entities[eid] = Entity(
            entity_id=eid, name=canonical, type=etype, description=" ".join(descriptions[:3]), aliases=all_aliases
        )
        for key in members:
            form_to_entity[key] = eid

    def lookup(ext: ChunkExtraction, name: str) -> str | None:
        low = name.lower()
        named = [e for e in ext.output.entities if e.name.lower() == low]  # a name beats an alias
        for ent in named or [e for e in ext.output.entities if low in (a.lower() for a in e.aliases)]:
            return form_to_entity.get(f"{ent.type}|{normalise_name(ent.name)}")
        return None

    relations: dict[tuple[str, str, str], Relation] = {}
    mentions: dict[tuple[str, str], Mention] = {}
    claims: dict[str, Claim] = {}
    for ext in extractions:
        for ent in ext.output.entities:
            eid = form_to_entity[f"{ent.type}|{normalise_name(ent.name)}"]
            mentions[(eid, ext.chunk_id)] = Mention(eid, ext.chunk_id, ext.doc_id)
        for rel in ext.output.relations:
            src, dst = lookup(ext, rel.source), lookup(ext, rel.target)
            if not src or not dst or src == dst:
                continue
            key = (src, dst, rel.type)
            current = relations.get(key)
            if current is None:
                rid = "r_" + hashlib.sha1("|".join(key).encode()).hexdigest()[:12]
                relations[key] = Relation(rid, src, dst, rel.type, rel.description, rel.weight, [ext.chunk_id])
            else:
                current.weight = max(current.weight, rel.weight)
                if ext.chunk_id not in current.chunk_ids:
                    current.chunk_ids.append(ext.chunk_id)
                if rel.description and rel.description not in current.description:
                    current.description = f"{current.description} {rel.description}".strip()
        for claim in ext.output.claims:
            eid = lookup(ext, claim.subject)
            if not eid:
                continue
            cid = (
                "c_" + hashlib.sha1(f"{eid}|{claim.type}|{claim.description}|{ext.chunk_id}".encode()).hexdigest()[:12]
            )
            claims[cid] = Claim(cid, eid, claim.type, claim.description, ext.chunk_id, ext.doc_id)

    neighbours: dict[str, set[str]] = defaultdict(set)
    for rel in relations.values():
        neighbours[rel.source_id].add(rel.target_id)
        neighbours[rel.target_id].add(rel.source_id)
        rel.chunk_ids.sort()
    for eid, ent in entities.items():
        ent.degree = len(neighbours[eid])
        if not ent.description:
            first = next(
                (
                    r.description
                    for r in sorted(relations.values(), key=lambda r: r.relation_id)
                    if eid in (r.source_id, r.target_id)
                ),
                "",
            )
            ent.description = first

    return ResolvedGraph(
        entities=sorted(entities.values(), key=lambda e: e.entity_id),
        relations=sorted(relations.values(), key=lambda r: r.relation_id),
        mentions=sorted(mentions.values(), key=lambda m: (m.entity_id, m.chunk_id)),
        claims=sorted(claims.values(), key=lambda c: c.claim_id),
        merges=merges,
    )
