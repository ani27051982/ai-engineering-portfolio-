# Author: Animesh Kumar Dubey

"""PostgreSQL with pgvector (needs DATABASE_URL; each test gets its own schema)."""

from __future__ import annotations

import threading
import time
from dataclasses import replace

import psycopg
import pytest
from fastapi.testclient import TestClient

from graphrag_kb.api import create_app
from graphrag_kb.cache import MemoryCache
from graphrag_kb.chunking import make_document
from graphrag_kb.migrate import MigrationError, applied_versions, discover, migrate
from graphrag_kb.models import IndexStats, Relation
from graphrag_kb.resolution import ResolvedGraph
from graphrag_kb.runtime import build_runtime
from graphrag_kb.store.memory import MemoryStore
from graphrag_kb.store.postgres import PostgresStore

from .conftest import API_KEY, DATABASE_URL, QUESTIONS, corpus_docs, offline_settings

pytestmark = pytest.mark.postgres


def pg_runtime(store):
    return build_runtime(offline_settings(api_keys=(API_KEY,)), store=store, cache=MemoryCache())


def test_migrations_are_recorded_and_idempotent(pg_schema):
    assert [v for v, _ in applied_versions(DATABASE_URL, pg_schema)] == [m.version for m in discover()]
    assert migrate(DATABASE_URL, pg_schema) == []


def test_edited_migration_is_reported(pg_schema, tmp_path):
    for m in discover():
        (tmp_path / f"{m.version:03d}_{m.name}.sql").write_text(m.sql + "\n-- edited\n")
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrate(DATABASE_URL, pg_schema, directory=tmp_path)


def test_sslmode_comes_from_the_url(pg_schema):
    sep = "&" if "?" in DATABASE_URL else "?"
    store = PostgresStore(f"{DATABASE_URL}{sep}sslmode=disable", schema=pg_schema)
    assert store.ping()
    with psycopg.connect(f"{DATABASE_URL}{sep}sslmode=disable") as conn:
        assert conn.info.get_parameters().get("sslmode", "disable") == "disable"
    store.close()


def test_document_upsert_and_cascading_delete(pg_store):
    doc = corpus_docs()[0]
    assert pg_store.upsert_document(doc) == "created"
    assert pg_store.upsert_document(replace(doc)) == "unchanged"
    changed = make_document(doc.content + "\nMore.\n", source=doc.source)
    assert pg_store.upsert_document(changed) == "updated"
    rt = pg_runtime(pg_store)
    rt.indexer.index_document(doc.doc_id)
    assert pg_store.stats()["chunks"] > 0
    assert pg_store.get_document(doc.doc_id).indexed_hash == changed.content_hash
    assert pg_store.delete_document(doc.doc_id) and pg_store.stats()["chunks"] == 0


@pytest.fixture(scope="module")
def indexed_pair():
    """The corpus indexed into Postgres and into memory, for parity checks."""
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    from .conftest import unique

    schema = unique("kg_test")
    migrate(DATABASE_URL, schema)
    store = PostgresStore(DATABASE_URL, schema=schema)
    pg = pg_runtime(store)
    mem = pg_runtime(MemoryStore())
    started = time.perf_counter()
    run = pg.indexer.index(corpus_docs())
    pg.index_seconds = time.perf_counter() - started
    mem.indexer.index(corpus_docs())
    yield pg, mem, run
    store.drop_schema()
    store.close()


def test_postgres_index_matches_memory(indexed_pair):
    pg, mem, run = indexed_pair
    assert run.status == "succeeded" and run.docs_extracted == 46
    assert {k: v for k, v in pg.store.stats().items()} == mem.store.stats()
    assert [e.name for e in pg.store.entities()] == [e.name for e in mem.store.entities()]
    assert pg.store.relations() == mem.store.relations()
    assert pg.store.all_claims() == mem.store.all_claims()
    assert [(c.community_id, c.entity_ids, c.parent_id) for c in pg.store.communities()] == [
        (c.community_id, c.entity_ids, c.parent_id) for c in mem.store.communities()
    ]
    assert pg.store.index_stats() == mem.store.index_stats()


def test_recursive_cte_paths_match_the_in_memory_walk(indexed_pair):
    pg, mem, _ = indexed_pair
    entities = pg.store.entities()
    seeds_sets = [
        [entities[0].entity_id],
        [e.entity_id for e in entities[3:6]],
        [max(entities, key=lambda e: e.degree).entity_id],
    ]
    for seeds in seeds_sets:
        for hops in (1, 2, 3):
            assert pg.store.enumerate_paths(seeds, hops) == mem.store.enumerate_paths(seeds, hops)
    assert pg.store.enumerate_paths(seeds_sets[2], 3, limit=7) == mem.store.enumerate_paths(seeds_sets[2], 3, limit=7)


def test_every_answer_matches_memory(indexed_pair):
    from graphrag_kb.evaluation import load_questions

    pg, mem, _ = indexed_pair
    for q in load_questions(QUESTIONS):
        for mode in ("naive", "local", "global", "auto"):
            a, b = pg.engine.query(q.question, mode), mem.engine.query(q.question, mode)
            assert (a.answer, a.mode, [c.chunk_id for c in a.citations]) == (
                b.answer,
                b.mode,
                [c.chunk_id for c in b.citations],
            ), (q.id, mode)


def test_vector_search(indexed_pair):
    pg, mem, _ = indexed_pair
    vector = pg.embedder.embed(["connection pool exhaustion after a deploy"])[0]
    assert [c.chunk_id for c, _ in pg.store.search_chunks(vector, 3)] == [
        c.chunk_id for c, _ in mem.store.search_chunks(vector, 3)
    ]
    ((top, score),) = pg.store.search_entities(pg.embedder.embed(["Ledger API (SERVICE)"])[0], 1)
    assert top.name == "Ledger API" and 0 < score <= 1.0001


def test_incremental_reindex_and_run_accounting(indexed_pair):
    pg, _, _ = indexed_pair
    again = pg.indexer.index(corpus_docs())
    assert again.docs_extracted == 0
    runs = pg.store.runs(2)
    assert runs[0].run_id == again.run_id and runs[1].docs_extracted == 46
    assert runs[1].prompt_tokens == 0 and runs[1].cost_usd == 0.0 and runs[1].extractor == "pattern-stand-in"


def test_graph_replace_is_atomic(pg_store):
    rt = pg_runtime(pg_store)
    rt.indexer.index(corpus_docs()[:5])
    before = pg_store.stats()
    entity = pg_store.entities()[0]
    broken = ResolvedGraph([entity], [Relation("r_bad", entity.entity_id, "e_missing", "OWNS", "", 5.0)], [], [], [])
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        pg_store.replace_graph(broken, IndexStats())
    assert pg_store.stats() == before


def test_graph_lock_serialises_two_stores(pg_store, pg_schema):
    other = PostgresStore(DATABASE_URL, schema=pg_schema)
    events: list[str] = []

    def hold():
        with pg_store.graph_lock():
            events.append("a-in")
            time.sleep(0.4)
            events.append("a-out")

    thread = threading.Thread(target=hold)
    thread.start()
    time.sleep(0.1)
    with other.graph_lock():
        events.append("b-in")
    thread.join()
    other.close()
    assert events == ["a-in", "a-out", "b-in"]


def test_api_on_postgres(pg_store):
    rt = pg_runtime(pg_store)
    rt.indexer.index(corpus_docs())
    client = TestClient(create_app(rt))
    assert client.get("/readyz").json()["store"] == "postgres"
    body = client.post("/query", json={"question": "Who leads the team that owns the Ledger API?"}).json()
    assert "Dana Whitlock" in body["answer"]
    doc = (
        "---\nid: team-ops\ntitle: Ops\ntype: team\nentity: Ops Guild\n---\n"
        "# Ops\n\nThe Ops Guild team is led by Priya Raman.\n"
    )
    r = client.post("/documents", json={"content": doc}, headers={"X-API-Key": API_KEY})
    assert r.status_code == 201
    assert any(d["doc_id"] == "team-ops" and d["indexed"] for d in client.get("/documents").json())
