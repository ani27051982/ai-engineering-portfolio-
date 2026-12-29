# Tests for index runs that fail half way, wait, or change their models: what one run leaves
# undone the next run must finish.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from graphrag_kb import indexer as indexer_mod
from graphrag_kb.api import create_app
from graphrag_kb.cache import MemoryCache
from graphrag_kb.chunking import make_document
from graphrag_kb.embeddings import HashingEmbedder
from graphrag_kb.extraction import LLMExtractor, PatternExtractor
from graphrag_kb.llm.base import LLMError, LLMResponse, UsageMeter
from graphrag_kb.llm.factory import MeteredChatModel
from graphrag_kb.runtime import build_runtime
from graphrag_kb.store.memory import MemoryStore

from .conftest import API_KEY, corpus_docs, offline_settings
from .helpers import ScriptedModel, extraction

TEAM = make_document(
    "---\nid: team-ops\ntitle: Operations Excellence team\ntype: team\nentity: Operations Excellence\n---\n"
    "# Operations Excellence team\n\nThe Operations Excellence team is led by Priya Raman.\n"
)
HEADERS = {"X-API-Key": API_KEY}


def fail_once(real):
    """``real``, but the first call raises."""
    calls = {"n": 0}

    def wrapped(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("stopped half way")
        return real(*args, **kwargs)

    return wrapped


def names(store) -> set[str]:
    return {e.name for e in store.entities()}


@pytest.fixture
def corpus_runtime(fresh_runtime):
    rt = fresh_runtime()
    rt.indexer.index(corpus_docs())
    return rt


def test_a_failed_graph_rebuild_is_repeated_by_the_next_run(corpus_runtime, monkeypatch):
    rt = corpus_runtime
    rt.store.upsert_document(TEAM)
    monkeypatch.setattr(indexer_mod, "resolve", fail_once(indexer_mod.resolve))
    with pytest.raises(RuntimeError):
        rt.indexer.index_document("team-ops")
    assert rt.store.index_state().graph_stale and "Operations Excellence" not in names(rt.store)
    run = rt.indexer.index_document("team-ops")
    assert "Operations Excellence" in names(rt.store) and not rt.store.index_state().graph_stale
    assert run.docs_extracted == 0  # the stored extraction was used, no second model call


def test_a_failed_rebuild_after_a_prune_is_repeated(corpus_runtime, monkeypatch):
    rt = corpus_runtime
    rt.indexer.index([TEAM])
    assert "Operations Excellence" in names(rt.store)
    monkeypatch.setattr(indexer_mod, "resolve", fail_once(indexer_mod.resolve))
    with pytest.raises(RuntimeError):
        rt.indexer.index(corpus_docs(), prune=True)
    rt.indexer.index(corpus_docs(), prune=True)
    assert "Operations Excellence" not in names(rt.store)


def test_a_failed_community_rebuild_is_repeated(corpus_runtime, monkeypatch):
    rt = corpus_runtime
    monkeypatch.setattr(rt.indexer.reporter, "report", fail_once(rt.indexer.reporter.report))
    with pytest.raises(RuntimeError):
        rt.indexer.index([TEAM])
    assert rt.store.community_revision() < rt.store.graph_revision()
    rt.indexer.index([])
    assert rt.store.community_revision() == rt.store.graph_revision()
    members = {e for c in rt.store.communities() for e in c.entity_ids}
    assert members == {e.entity_id for e in rt.store.entities()}


def test_a_repeated_upload_finishes_what_the_first_one_left(corpus_runtime, monkeypatch):
    corpus_runtime.settings = offline_settings(api_keys=(API_KEY,))
    client = TestClient(create_app(corpus_runtime), raise_server_exceptions=False)
    monkeypatch.setattr(indexer_mod, "resolve", fail_once(indexer_mod.resolve))
    body = {"content": TEAM.content}
    assert client.post("/documents", json=body, headers=HEADERS).status_code == 500
    again = client.post("/documents", json=body, headers=HEADERS)
    assert again.status_code == 201 and again.json()["result"] == "unchanged"
    assert "Operations Excellence" in names(corpus_runtime.store)
    assert client.post("/documents", json=body, headers=HEADERS).status_code == 200


def test_a_document_changed_while_it_was_extracted_stays_pending(fresh_runtime):
    rt = fresh_runtime()
    rt.store.upsert_document(TEAM)
    newer = make_document(TEAM.content + "\nThe team was founded in 2024.\n")
    extract = rt.indexer.extractor.extract

    def slow(chunk, doc):
        rt.store.upsert_document(newer)
        return extract(chunk, doc)

    rt.indexer.extractor.extract = slow
    run = rt.indexer.index_document("team-ops")
    stored = rt.store.get_document("team-ops")
    assert run.docs_extracted == 0 and stored.indexed_hash != stored.content_hash


class PickyExtractor(PatternExtractor):
    """Fails for every document whose id starts with "bad"."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def extract(self, chunk, doc):
        if doc.doc_id.startswith("bad"):
            raise self.error
        return super().extract(chunk, doc)


def test_one_failing_document_does_not_stop_the_others(fresh_runtime):
    rt = fresh_runtime(api_keys=(API_KEY,))
    rt.indexer.extractor = PickyExtractor(ValueError("input is too long"))
    client = TestClient(create_app(rt), raise_server_exceptions=False)
    bad = {"content": "# Bad\n\nA sentence.\n", "doc_id": "bad-1"}
    assert client.post("/documents", json=bad, headers=HEADERS).status_code == 500
    assert client.post("/documents", json={"content": TEAM.content}, headers=HEADERS).status_code == 201
    rt.store.upsert_document(corpus_docs()[0])
    run = client.post("/index", json={}, headers=HEADERS).json()["run"]
    assert run["status"] == "partial" and run["docs_extracted"] == 1
    assert run["failures"] == ["bad-1: input is too long"]
    pending = [d["doc_id"] for d in client.get("/documents").json() if not d["indexed"]]
    assert pending == ["bad-1"]


def test_an_outage_ends_the_run(fresh_runtime):
    rt = fresh_runtime()
    rt.indexer.extractor = PickyExtractor(LLMError("HTTP 503", transient=True))
    with pytest.raises(LLMError):
        rt.indexer.index([make_document("# Bad\n\nA sentence.\n", doc_id="bad-1"), TEAM])
    assert rt.store.runs()[0].status == "failed"
    assert all(d.indexed_hash is None for d in rt.store.list_documents())


def test_a_relation_without_a_description_can_be_indexed_and_asked(fresh_runtime):
    rt = fresh_runtime()

    class Model:
        name, prompt_version = "model", "v"

        def extract(self, chunk, doc):
            return extraction(
                chunk.chunk_id,
                doc.doc_id,
                entities=[{"name": "Payments", "type": "TEAM"}, {"name": "Ledger API", "type": "SERVICE"}],
                relations=[{"source": "Payments", "target": "Ledger API", "type": "OWNS", "weight": 8}],
            )

    rt.indexer.extractor = Model()
    rt.indexer.index([make_document("# Ledger API\n\nThe Payments team owns the Ledger API.\n", doc_id="ledger")])
    result = rt.engine.query("Who owns the Ledger API?")
    assert not result.refused and "Payments" in result.answer


class OtherEmbedder(HashingEmbedder):
    def __init__(self, dim: int) -> None:
        super().__init__(dim)
        self.name = "other"

    def embed(self, texts):
        return [[-x for x in vector] for vector in super().embed(texts)]


def test_another_embedder_makes_every_vector_again(corpus_runtime):
    rt = corpus_runtime
    rt.indexer.embedder = other = OtherEmbedder(rt.settings.embedding_dim)
    rt.indexer.index([])  # not even --full is needed
    assert all(c.embedding == other.embed([c.text])[0] for c in rt.store.all_chunks())
    assert all(e.embedding == other.embed([indexer_mod._entity_text(e)])[0] for e in rt.store.entities())
    assert all(r.embedding == other.embed([r.text()])[0] for r in rt.store.reports())
    state = rt.store.index_state()
    assert state.entity_embedder == state.report_embedder == "other"


def test_a_changed_dimension_in_memory_mode_does_not_mix_vectors(corpus_runtime):
    rt = corpus_runtime
    short = HashingEmbedder(64)
    assert rt.store.search_chunks(short.embed(["Payments"])[0], 5) == []
    rt.indexer.embedder = short
    rt.indexer.index([])
    assert len(rt.store.search_chunks(short.embed(["Payments"])[0], 5)) == 5


def test_a_full_run_asks_the_model_again_for_a_skipped_chunk():
    good = json.dumps({"entities": [{"name": "Ops", "type": "TEAM"}]})
    model = ScriptedModel("{broken", "{broken", good)
    settings, cache, meter = offline_settings(), MemoryCache(), UsageMeter()
    rt = build_runtime(settings, store=MemoryStore(), cache=cache)
    rt.indexer.extractor = LLMExtractor(MeteredChatModel(model, meter, cache))
    doc = make_document("# Ops\n\nThe Ops team.\n", doc_id="ops")
    assert rt.indexer.index([doc]).chunks_skipped == 1
    assert rt.indexer.index([doc], full=True).chunks_skipped == 0 and "Ops" in names(rt.store)
    calls = len(model.prompts)
    rt.indexer.index([doc], full=True)
    assert len(model.prompts) == calls + 1  # a full run never reads a cached reply


def test_questions_are_answered_while_an_index_run_waits_for_the_model(corpus_runtime):
    rt = corpus_runtime
    started, release = threading.Event(), threading.Event()
    extract = rt.indexer.extractor.extract

    def slow(chunk, doc):
        started.set()
        release.wait(10)
        return extract(chunk, doc)

    rt.indexer.extractor.extract = slow
    thread = threading.Thread(target=rt.indexer.index, args=([TEAM],))
    thread.start()
    try:
        assert started.wait(10)
        begin = time.perf_counter()
        answer: list = []
        asker = threading.Thread(target=lambda: answer.append(rt.engine.query("Who leads the Payments team?")))
        asker.start()
        asker.join(5)
        assert answer and time.perf_counter() - begin < 5
    finally:
        release.set()
        thread.join(10)
    assert "Operations Excellence" in names(rt.store)


def test_a_run_counts_only_its_own_tokens(fresh_runtime):
    rt = fresh_runtime()
    meter = rt.meter
    extract = rt.indexer.extractor.extract

    def with_a_question_in_between(chunk, doc):
        meter.record(LLMResponse("", "m", 10, 1))
        other = threading.Thread(target=meter.record, args=(LLMResponse("", "m", 1000, 100),))
        other.start()
        other.join()
        return extract(chunk, doc)

    rt.indexer.extractor.extract = with_a_question_in_between
    run = rt.indexer.index([TEAM])
    chunks = run.chunks_extracted
    assert (run.prompt_tokens, run.completion_tokens, run.llm_calls) == (10 * chunks, chunks, chunks)
    assert meter.snapshot()["prompt_tokens"] == 1010 * chunks


def test_deleted_documents_are_not_counted_as_extracted(corpus_runtime):
    rt = corpus_runtime
    run = rt.indexer.index(corpus_docs()[:40], prune=True)
    assert (run.docs_seen, run.docs_extracted, run.docs_deleted) == (40, 0, 6)


def test_pruning_with_an_empty_list_is_refused(corpus_runtime):
    with pytest.raises(ValueError, match="empty"):
        corpus_runtime.indexer.index([], prune=True)
    assert len(corpus_runtime.store.list_documents()) == 46


def test_a_snapshot_of_the_previous_version_is_loaded_and_repaired(tmp_path):
    """It has no index revision, embedder names or revision key, and may lack a document in the graph."""
    path = tmp_path / "old.json"
    build_runtime(offline_settings(), store=MemoryStore(path), cache=MemoryCache()).indexer.index(corpus_docs())
    data = json.loads(path.read_text())
    for key in ("index_revision", "graph_index_revision", "entity_embedder", "report_embedder", "revision_key"):
        del data[key]
    for chunk in data["chunks"]:
        del chunk["embedder"]
    for run in data["runs"]:
        del run["docs_deleted"], run["failures"]
    data["entities"] = [e for e in data["entities"] if e["name"] != "Payments"]
    path.write_text(json.dumps(data))
    rt = build_runtime(offline_settings(), store=MemoryStore(path), cache=MemoryCache())
    assert rt.store.index_state().graph_stale and rt.store.runs()[0].docs_deleted == 0
    run = rt.indexer.index(corpus_docs())
    assert run.docs_extracted == 0 and "Payments" in names(rt.store)


def test_embedding_again_goes_on_where_a_stopped_run_ended(corpus_runtime, monkeypatch):
    rt = corpus_runtime
    monkeypatch.setattr(indexer_mod, "EMBED_AGAIN_BATCH", 10)
    rt.indexer.embedder = other = OtherEmbedder(rt.settings.embedding_dim)
    texts = {c.text for c in rt.store.all_chunks()}
    embed, sent, stop_after = other.embed, [], 25

    def limited(batch):
        chunks = [t for t in batch if t in texts]
        if len(sent) + len(chunks) > stop_after:
            raise LLMError("HTTP 503", transient=True)
        sent.extend(chunks)
        return embed(batch)

    other.embed = limited
    with pytest.raises(LLMError):
        rt.indexer.index([])
    assert [c.embedder for c in rt.store.all_chunks()].count("other") == 20
    stop_after = 10_000
    rt.indexer.index([])
    assert len(sent) == len(texts)  # no chunk was paid for twice
    assert all(c.embedder == "other" for c in rt.store.all_chunks())


def test_an_answered_upload_is_saved_while_a_longer_run_goes_on(tmp_path):
    path = tmp_path / "graph.json"
    rt = build_runtime(offline_settings(), store=MemoryStore(path), cache=MemoryCache())
    with rt.store.batch():  # another index run that is still waiting for its model
        rt.store.upsert_document(TEAM)
        rt.indexer.index([], only=TEAM.doc_id)
        assert "Operations Excellence" in names(MemoryStore(path))
