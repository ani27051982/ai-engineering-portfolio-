# Tests for Louvain community detection, paths, community reports, incremental
# reindex and snapshots.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from graphrag_kb.community import _split_disconnected, build_adjacency, detect_communities, louvain, modularity
from graphrag_kb.models import Relation
from graphrag_kb.reports import ExtractiveReporter, LLMReporter, report_inputs, strip_label
from graphrag_kb.store.base import enumerate_paths_in_memory
from graphrag_kb.store.memory import MemoryStore

from .conftest import corpus_docs
from .helpers import ScriptedModel


def _rel(i: int, a: str, b: str, w: float = 5.0) -> Relation:
    return Relation(f"r{i:02d}", a, b, "DEPENDS_ON", "", w)


def two_cliques() -> tuple[list[str], list[Relation]]:
    nodes = [f"n{i}" for i in range(8)]
    rels, k = [], 0
    for group in (nodes[:4], nodes[4:]):
        for i, a in enumerate(group):
            for b in group[i + 1 :]:
                rels.append(_rel(k, a, b))
                k += 1
    rels.append(_rel(k, "n3", "n4", 1.0))
    return nodes, rels


def test_louvain_finds_two_cliques_and_raises_modularity():
    nodes, rels = two_cliques()
    adj = build_adjacency(nodes, rels)
    h = louvain(adj, seed=7)
    level0 = h.levels[0]
    assert len(set(level0.values())) == 2
    assert level0["n0"] == level0["n3"] != level0["n4"]
    assert h.modularity[0] > modularity(adj, {n: n for n in nodes})


def test_louvain_is_deterministic_for_a_seed():
    nodes, rels = two_cliques()
    a, _ = detect_communities(nodes, rels, seed=3)
    b, _ = detect_communities(list(reversed(nodes)), rels, seed=3)
    assert [(c.community_id, c.entity_ids) for c in a] == [(c.community_id, c.entity_ids) for c in b]


def test_communities_are_hierarchical_with_parents():
    nodes, rels = two_cliques()
    communities, _ = detect_communities([*nodes, "lonely"], rels)
    levels = {c.level for c in communities}
    assert 0 in levels
    top = max(levels)
    for c in communities:
        if c.level < top:
            assert c.parent_id and c.parent_id.startswith(f"L{c.level + 1}-")
    assert any(c.entity_ids == ["lonely"] for c in communities if c.level == 0)


def test_communities_are_connected():
    nodes = ["a", "b", "c", "d"]
    communities, _ = detect_communities(nodes, [_rel(0, "a", "b"), _rel(1, "c", "d")])
    for c in communities:
        if len(c.entity_ids) > 1:
            assert c.entity_ids in (["a", "b"], ["c", "d"])


def test_a_community_that_louvain_leaves_in_two_parts_is_split():
    adjacency = build_adjacency(["a", "b", "c", "d"], [_rel(0, "a", "b"), _rel(1, "c", "d")])
    split = _split_disconnected(adjacency, dict.fromkeys("abcd", "x"))
    assert split["a"] == split["b"] != split["c"] == split["d"]


def test_paths_are_simple_and_ordered():
    rels = [_rel(0, "a", "b"), _rel(1, "b", "c"), _rel(2, "c", "a"), _rel(3, "c", "d")]
    paths = enumerate_paths_in_memory(rels, ["a"], 3)
    assert all(len(set(p.entity_ids)) == len(p.entity_ids) for p in paths)
    assert [len(p.relation_ids) for p in paths] == sorted(len(p.relation_ids) for p in paths)
    assert ("a", "b", "c", "d") in {p.entity_ids for p in paths}
    assert len(enumerate_paths_in_memory(rels, ["a"], 3, limit=2)) == 2


def test_strip_label():
    assert strip_label("Risk: the vendor is single region.") == "The vendor is single region."
    assert strip_label("No label here.") == "No label here."


def test_extractive_and_llm_reports(indexed):
    store = indexed.store
    items = report_inputs(store.communities(0), store.entities(), store.relations(), store.all_claims())
    item = max(items, key=lambda i: len(i.community.entity_ids))
    report = ExtractiveReporter(5).report(item)
    assert report.findings and len(report.findings) <= 5
    assert all(set(f.chunk_ids) <= item.chunk_ids() for f in report.findings)
    cid = sorted(item.chunk_ids())[0]
    good = (
        '{"title": "T", "summary": "S", "rating": 7, "findings": [{"summary": "a", "explanation": "b",'
        f' "chunk_ids": ["{cid}"]}}]}}'
    )
    llm = LLMReporter(ScriptedModel(good)).report(item)
    assert llm.title == "T" and llm.generator.startswith("llm:scripted")
    unknown = (
        '{"title": "T", "summary": "S", "rating": 7,'
        ' "findings": [{"summary": "a", "explanation": "b", "chunk_ids": ["x#9"]}]}'
    )
    fallback = LLMReporter(ScriptedModel(unknown)).report(item)
    assert fallback.findings == ExtractiveReporter(12).report(item).findings  # the extractive fallback
    assert fallback.input_hash == item.input_hash(LLMReporter(ScriptedModel(unknown)).name)


def test_index_counts_on_the_corpus(indexed):
    stats = indexed.store.stats()
    assert stats["documents"] == 46 and stats["chunks"] > 100
    assert stats["entities"] > 50 and stats["relations"] > 100 and stats["claims"] > 100
    assert stats["community_revision"] == stats["graph_revision"]
    assert all(r.embedding for r in indexed.store.reports())


def test_incremental_reindex_extracts_only_changed_documents(fresh_runtime):
    rt = fresh_runtime()
    docs = corpus_docs()
    first = rt.indexer.index(docs)
    assert first.docs_extracted == 46 and first.reports_generated > 0
    again = rt.indexer.index(docs)
    assert again.docs_extracted == 0 and again.chunks_extracted == 0
    from graphrag_kb.chunking import make_document

    changed = [
        d if d.doc_id != "team-search" else make_document(d.content + "\nExtra note.\n", source=d.source) for d in docs
    ]
    third = rt.indexer.index(changed)
    assert third.docs_extracted == 1
    assert third.reports_reused > 0  # communities whose inputs did not change keep their reports
    assert [r.mode for r in rt.store.runs(3)] == ["incremental"] * 3


def test_prune_removes_documents(fresh_runtime):
    rt = fresh_runtime()
    docs = corpus_docs()
    rt.indexer.index(docs)
    only_there = {c.chunk_id for c in rt.store.all_chunks() if c.doc_id == docs[-1].doc_id}
    rt.indexer.index(docs[:-1], prune=True)
    assert rt.store.stats()["documents"] == 45
    evidence = {c for r in rt.store.relations() for c in r.chunk_ids}
    evidence |= {c.chunk_id for c in rt.store.all_claims()}
    evidence |= {c for r in rt.store.reports() for f in r.findings for c in f.chunk_ids}
    assert only_there and not only_there & evidence
    expected = fresh_runtime()
    expected.indexer.index(docs[:-1])
    assert [e.name for e in rt.store.entities()] == [e.name for e in expected.store.entities()]


def test_snapshot_round_trip(tmp_path, fresh_runtime):
    path = tmp_path / "graph.json"
    rt = fresh_runtime()
    rt.store = MemoryStore(path)
    rt.indexer.store = rt.store
    rt.indexer.index(corpus_docs()[:6])
    reloaded = MemoryStore(path)
    assert reloaded.stats() == rt.store.stats()
    assert reloaded.relations() == rt.store.relations()
    assert [r.input_hash for r in reloaded.reports()] == [r.input_hash for r in rt.store.reports()]
