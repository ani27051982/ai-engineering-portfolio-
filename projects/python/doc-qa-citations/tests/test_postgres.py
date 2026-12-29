# Author: Animesh Kumar Dubey

"""Against a real PostgreSQL with pgvector: skipped unless DATABASE_URL is set.

    DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/docqa \\
        python -m pytest -m postgres

Every test works in a schema of its own (docqa_test_<random>) and drops it afterwards.
"""

import shutil
import threading

import psycopg
import pytest
from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.blobs import BlobCorrupt, BlobMissing
from docqa.embeddings import HashingEmbedder
from docqa.migrate import MIGRATIONS_DIR, MigrationError, applied_versions, discover, migrate
from docqa.outage import is_outage, is_slow_statement
from docqa.pgstore import PgStore
from docqa.service import DocQA
from docqa.store import EmbedderMismatch
from docqa.text import TEXT_VERSION
from tests.conftest import API_KEY, DATABASE_URL, SAMPLE_DIR, OtherEmbedder, pg_settings

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not set"),
]
QUESTIONS = [
    "How many days of annual leave do full-time employees get?",
    "What is the hotel limit per night in Paris?",
    "Can I use a USB stick on my work laptop?",
    "Can employees bring their dogs to the office?",
]


def _store(schema: str) -> PgStore:
    return PgStore(DATABASE_URL, schema, max_size=2)


def test_migrations_apply_once_and_detect_edits(pg_schema):
    first = migrate(DATABASE_URL, pg_schema)
    assert [m.version for m in first] == [m.version for m in discover()] == [1, 2, 3]
    assert migrate(DATABASE_URL, pg_schema) == []  # nothing pending
    assert applied_versions(DATABASE_URL, pg_schema) == [(1, "documents_and_chunks"),
                                                         (2, "question_events"),
                                                         (3, "text_version")]
    store = _store(pg_schema)
    try:
        with store.pool.connection() as conn:
            conn.execute("UPDATE schema_migrations SET checksum = 'edited' WHERE version = 2")
    finally:
        store.close()
    with pytest.raises(MigrationError, match="was changed after it was applied"):
        migrate(DATABASE_URL, pg_schema)


def test_schema_has_vector_fulltext_and_terms_indexes(pg_schema):
    store = _store(pg_schema)
    try:
        with store.pool.connection() as conn:
            indexes = dict(conn.execute(
                "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = %s "
                "AND tablename = 'chunks'", (pg_schema,)).fetchall())
            generated = conn.execute(
                "SELECT attgenerated FROM pg_attribute WHERE attrelid = 'chunks'::regclass "
                "AND attname = 'tsv'").fetchone()[0]
        assert "USING hnsw (embedding vector_cosine_ops)" in indexes["chunks_embedding_hnsw_idx"]
        assert "USING gin (tsv)" in indexes["chunks_tsv_gin_idx"]
        assert "USING gin (terms)" in indexes["chunks_terms_gin_idx"]
        assert generated == "s"  # GENERATED ALWAYS ... STORED
        assert store.embedding_dim() == 1024
    finally:
        store.close()


def test_sample_corpus_is_stored_once(pg_sample_qa):
    assert pg_sample_qa.store.counts() == {"documents": 5, "chunks": 38}  # same as SQLite
    revision = pg_sample_qa.store.revision()
    again = pg_sample_qa.ingest_paths([SAMPLE_DIR / "employee-handbook.pdf"])
    assert again[0].result.created is False
    assert pg_sample_qa.store.revision() == revision  # nothing changed
    doc = pg_sample_qa.store.get_document("783d81be6441fbb4")
    chunk = next(c for c in pg_sample_qa.store.load_chunks()[0] if c.doc_id == doc.id)
    page = pg_sample_qa.store.page_text(doc.id, chunk.page)
    assert page[chunk.start:chunk.end] == chunk.text  # offsets survive the round trip


def test_changed_file_with_the_same_name_replaces_the_previous_version(tmp_path, pg_schema):
    qa = DocQA(pg_settings(tmp_path, pg_schema))
    try:
        first = qa.ingest_bytes(b"The lab opens at seven. Visitors sign in at the desk.",
                                "lab.txt")
        second = qa.ingest_bytes(b"The lab opens at eight. Visitors sign in at the desk.",
                                 "lab.txt")
        assert second.created and second.replaced == first.document.id
        assert [d.id for d in qa.store.list_documents()] == [second.document.id]
        assert qa.store.counts()["chunks"] == second.document.chunks
        assert qa.store.revision() == 2
    finally:
        qa.close()


@pytest.mark.parametrize("mode", ["pg", "pg-fts", "pg-vector"])
def test_pg_modes_find_the_right_page(pg_sample_qa, mode):
    hits = pg_sample_qa.search("hotel limit per night in Paris", mode, 3)
    assert len(hits) == 3
    assert (hits[0].chunk.title, hits[0].chunk.page) == ("Travel and Expense Policy", 2)
    top = hits[0].to_dict()
    assert top["bm25"] is None  # the keyword side is Postgres full-text here
    if mode == "pg":
        assert top["fts"]["rank"] == 1 and top["vector"]["rank"] == 1
        assert top["score"] == pytest.approx(2 / 61, abs=1e-6)  # RRF, both ranked it first


def test_pg_vector_equals_the_numpy_vector_search(pg_sample_qa):
    for question in QUESTIONS:
        sql_hits = pg_sample_qa.search(question, "pg-vector", 10)
        numpy_hits = pg_sample_qa.search(question, "vector", 10)
        assert [h.chunk.id for h in sql_hits] == [h.chunk.id for h in numpy_hits]
        assert [h.score for h in sql_hits] == pytest.approx([h.score for h in numpy_hits],
                                                            abs=1e-5)


def test_the_hnsw_index_serves_the_vector_query(pg_sample_qa):
    store = pg_sample_qa.store
    q = HashingEmbedder().embed(["hotel limit"])[0]
    with store.pool.connection() as conn, conn.transaction():
        conn.execute("SET LOCAL enable_seqscan = off")  # 38 rows: force the index plan
        plan = "\n".join(r[0] for r in conn.execute(
            "EXPLAIN SELECT id FROM chunks ORDER BY embedding <=> %s LIMIT 5", (q,)))
    assert "chunks_embedding_hnsw_idx" in plan


def test_support_gate_idf_from_sql_equals_the_bm25_idf(pg_sample_qa):
    retriever = pg_sample_qa.retriever
    for question in QUESTIONS:
        sql_idf = retriever.idf_for(question, "pg")
        from docqa.text import tokenize

        for term in set(tokenize(question)):
            assert sql_idf(term) == pytest.approx(retriever.idf(term), abs=1e-12), term


def test_ask_in_pg_mode_cites_and_refuses(pg_sample_qa):
    answer = pg_sample_qa.ask(QUESTIONS[0])
    assert answer.mode == "pg" and not answer.refused
    assert (answer.citations[0].title, answer.citations[0].page) == ("Employee Handbook", 3)
    assert "27 days" in answer.answer
    refused = pg_sample_qa.ask(QUESTIONS[3])
    assert refused.refused and refused.support == pytest.approx(
        pg_sample_qa.ask(QUESTIONS[3], mode="hybrid").support)


def test_reembedding_with_another_dimension_changes_the_column(tmp_path, pg_schema):
    settings = pg_settings(tmp_path, pg_schema)
    first = DocQA(settings, embedder=HashingEmbedder(1024))
    first.ingest_paths([SAMPLE_DIR / "office-guide.md"])
    first.close()
    second = DocQA(settings, embedder=HashingEmbedder(256))  # re-embeds in __init__
    try:
        assert second.store.embedding_dim() == 256
        assert second.store.embedder_name() == "hashing-stand-in-256"
        hits = second.search("bike storage", "pg-vector", 2)
        assert hits and hits[0].chunk.title == "Alder Falls Office Guide"
        with pytest.raises(ValueError, match="re-embed the corpus first"):
            second.store.add_document(*_parsed_with_vectors(HashingEmbedder(1024)))
    finally:
        second.close()


def _parsed_with_vectors(embedder):
    from docqa.ingest import chunk_page, parse_document

    doc = parse_document(b"Another file. It has two sentences.", "another.txt")
    chunks = chunk_page(doc.pages[0], 1)
    return doc, chunks, embedder.embed([c.text for c in chunks]), embedder.name


def test_concurrent_ingest_of_the_same_file_stores_it_once(tmp_path, pg_schema):
    settings = pg_settings(tmp_path, pg_schema)
    data = (SAMPLE_DIR / "travel-expense-policy.pdf").read_bytes()
    services = [DocQA(settings) for _ in range(2)]
    barrier = threading.Barrier(2)
    results = []

    def ingest(qa):
        barrier.wait()
        results.append(qa.ingest_bytes(data, "travel-expense-policy.pdf"))

    threads = [threading.Thread(target=ingest, args=(qa,)) for qa in services]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert sorted(r.created for r in results) == [False, True]
        assert services[0].store.counts() == {"documents": 1, "chunks": 9}
    finally:
        for qa in services:
            qa.close()


def test_upload_blobs_and_ingest_jobs(pg_schema):
    store = _store(pg_schema)
    try:
        digest = store.put_blob(b"some bytes")
        assert store.put_blob(b"some bytes") == digest  # content addressed, no duplicate
        assert store.get_blob(digest) == b"some bytes"
        with pytest.raises(BlobMissing):
            store.get_blob("0" * 64)
        with store.pool.connection() as conn:
            conn.execute("UPDATE upload_blobs SET data = 'other', size_bytes = 5")
        with pytest.raises(BlobCorrupt):
            store.get_blob(digest)

        job = store.queue_job("a" * 16, "a" * 64, "a.pdf", "req-1")
        assert (job.status, job.attempts, job.correlation_id) == ("queued", 0, "req-1")
        store.finish_job("a" * 16, "a" * 64, "a.pdf", "failed", 3, error="boom")
        assert store.get_job("a" * 16).error == "boom"
        assert store.job_counts() == {"queued": 0, "ingested": 0, "failed": 1}
        assert store.queue_job("a" * 16, "a" * 64, "a.pdf", "req-2").attempts == 0
    finally:
        store.close()


def test_question_events_are_stored_once_per_event_id(pg_schema):
    store = _store(pg_schema)
    payload = {"event_id": "e" * 32, "occurred_at": "2026-12-16T04:00:17.408Z",
               "question_sha256": "c" * 64, "refused": False, "reason": None, "support": 1.0,
               "citation_count": 1, "source_count": 5, "latency_ms": 5.6,
               "generator": "extractive-stand-in", "mode": "pg", "cache_hit": True,
               "top_source": {"doc_id": "783d81be6441fbb4", "page": 3}}
    try:
        assert store.record_question(payload) is True
        assert store.record_question(payload) is False  # a redelivered event
        refused = {**payload, "event_id": "f" * 32, "refused": True, "support": 0.2,
                   "cache_hit": False}
        store.record_question(refused)
        with store.pool.connection() as conn:
            row = conn.execute("SELECT questions, refused, refusal_rate, cache_hits, "
                               "distinct_questions FROM question_daily").fetchone()
        assert row[0] == 2 and row[1] == 1 and float(row[2]) == 0.5
        assert row[3] == 1 and row[4] == 1
    finally:
        store.close()


def test_api_on_postgres_uploads_and_answers_from_the_pg_mode(tmp_path, pg_schema):
    settings = pg_settings(tmp_path, pg_schema, api_key=API_KEY)
    qa = DocQA(settings)
    try:
        client = TestClient(create_app(settings, qa))
        pdf = SAMPLE_DIR / "travel-expense-policy.pdf"
        created = client.post("/documents", files={"file": (pdf.name, pdf.read_bytes())},
                              headers={"X-API-Key": API_KEY})
        assert created.status_code == 201 and created.json()["chunks"] == 9
        health = client.get("/health").json()
        assert health["store"] == "postgres" and health["ask_mode"] == "pg"
        assert {"pg", "pg-fts", "pg-vector", "hybrid"} <= set(health["modes"])
        body = client.post("/ask", json={"question": QUESTIONS[1]}).json()
        assert body["mode"] == "pg" and not body["refused"]
        assert body["citations"][0]["page"] == 2 and "fts" in body["sources"][0]
        assert client.post("/search", json={"query": "per diem", "mode": "pg-fts"}
                           ).status_code == 200
    finally:
        qa.close()


def test_a_question_without_a_word_has_no_neighbours(pg_sample_qa):
    for mode in ("pg", "pg-fts", "pg-vector"):  # the cosine distance to a zero vector is NaN
        assert pg_sample_qa.search("???", mode, 5) == []


def test_text_in_other_scripts_is_found_in_every_mode(tmp_path, pg_schema):
    qa = DocQA(pg_settings(tmp_path, pg_schema))
    try:
        qa.ingest_bytes(b"*** --- ***", "rule.txt")  # a passage with a zero vector
        qa.ingest_bytes("Die Größe beträgt genau zwölf Meter.".encode(), "masse.txt")
        qa.ingest_bytes("कर्मचारियों को हर साल 27 दिन की छुट्टी मिलती है।".encode(), "leave.txt")
        for question, slug in (("Größe zwölf", "masse"), ("साल छुट्टी", "leave")):
            for mode in ("pg", "pg-fts", "pg-vector", "bm25", "hybrid"):
                assert qa.search(question, mode, 1)[0].chunk.slug == slug, (question, mode)
        assert all(h.chunk.slug != "rule" for h in qa.search("Größe", "pg-vector", 5))
        answer = qa.ask("हर साल कितने दिन की छुट्टी मिलती है?")
        assert answer.mode == "pg" and "27 दिन" in answer.answer
    finally:
        qa.close()


def test_a_correction_that_equals_another_file_retires_the_old_version(tmp_path, pg_schema):
    qa = DocQA(pg_settings(tmp_path, pg_schema))
    try:
        qa.ingest_bytes(b"The limit is 100 EUR per night.", "a.txt")
        old = qa.ingest_bytes(b"The limit is 200 EUR per night.", "b.txt").document
        result = qa.ingest_bytes(b"The limit is 100 EUR per night.", "b.txt")
        assert not result.created and result.replaced == old.id
        assert [d.source for d in qa.store.list_documents()] == ["a.txt"]
        assert qa.store.revision() == 3
    finally:
        qa.close()


def test_vectors_of_two_models_with_the_same_length_are_not_mixed(tmp_path, pg_schema):
    settings = pg_settings(tmp_path, pg_schema)
    running = DocQA(settings)
    try:
        running.ingest_bytes(b"The office opens at seven.", "office.txt")
        DocQA(settings, embedder=OtherEmbedder(1024)).close()  # re-embeds the corpus
        for call in (lambda: running.ingest_bytes(b"Parking is free.", "parking.txt"),
                     lambda: running.search("office", "pg-vector", 1),
                     lambda: running.search("office", "vector", 1)):
            with pytest.raises(EmbedderMismatch):
                call()
        assert running.store.counts()["documents"] == 1
        assert running.search("office", "pg-fts", 1)
    finally:
        running.close()


def test_a_database_of_the_previous_release_keeps_working_and_is_rebuilt(tmp_path, pg_schema):
    before = tmp_path / "before"
    before.mkdir()
    for name in ("001_documents_and_chunks.sql", "002_question_events.sql"):
        shutil.copy(MIGRATIONS_DIR / name, before)
    migrate(DATABASE_URL, pg_schema, before)
    data = b"The office opens at seven."
    settings = pg_settings(tmp_path, pg_schema)
    qa = DocQA(settings)  # applies migration 003
    try:
        document = qa.ingest_bytes(data, "office.txt").document
        with qa.store.pool.connection() as conn:
            # what a replica of the previous release writes while both run: no text_version
            conn.execute("INSERT INTO documents (id, slug, title, source, content_type, sha256, "
                         "pages) VALUES (%s, 'x', 'x', 'x.txt', 'text/plain', %s, 1)",
                         ("a" * 16, "a" * 64))
            conn.execute("UPDATE documents SET text_version = DEFAULT")
            conn.execute("UPDATE chunks SET text = 'old rules'")
        assert qa.store.text_version("a" * 16) == 1
        again = qa.ingest_bytes(data, "office.txt")
        assert again.created and again.document.id == document.id and again.replaced is None
        assert qa.store.text_version(document.id) == TEXT_VERSION
        assert [c.text for c in qa.store.load_chunks()[0]] == [data.decode()]
        assert not qa.ingest_bytes(data, "office.txt").created
    finally:
        qa.close()


def test_an_ingested_job_is_counted_while_its_document_is_stored(tmp_path, pg_schema):
    qa = DocQA(pg_settings(tmp_path, pg_schema))
    try:
        for text in (b"The limit is 100 EUR.", b"The limit is 120 EUR."):
            doc = qa.ingest_bytes(text, "limits.txt").document
            qa.store.start_attempt(doc.id, doc.sha256, doc.source, 1)
            qa.store.finish_job(doc.id, doc.sha256, doc.source, "ingested", 1)
        assert qa.store.job_counts() == {"queued": 0, "ingested": 1, "failed": 0}
    finally:
        qa.close()


def test_an_outage_is_told_from_data_that_postgres_refuses(pg_schema):
    store = _store(pg_schema)

    def error_of(sql, args=()):
        with pytest.raises(psycopg.Error) as caught, store.pool.connection() as conn:
            conn.execute(sql, args)
        return caught.value

    try:
        assert is_outage(error_of("SELECT pg_terminate_backend(pg_backend_pid())"))
        assert is_outage(error_of("SELECT 1 FROM not_migrated_yet"))
        with store.pool.connection() as conn:
            conn.execute("SELECT 1 FROM corpus_state FOR UPDATE")  # a dropped one is replaced
            assert conn.execute("SHOW statement_timeout").fetchone()[0] == "1min"
            assert conn.execute("SHOW lock_timeout").fetchone()[0] == "30s"
            with conn.transaction():
                conn.execute("LOCK TABLE chunks")
                waiting = error_of("SET lock_timeout = 50; SELECT 1 FROM chunks")
        assert is_outage(waiting) and not is_slow_statement(waiting)
        assert is_slow_statement(error_of("SET statement_timeout = 50; SELECT pg_sleep(5)"))
        assert not is_outage(error_of("SELECT %s::text", ("a\x00b",)))
        assert not is_outage(error_of("INSERT INTO ingest_jobs (doc_id, sha256, source, status) "
                                      "VALUES ('a', 'b', 'c', 'unknown')"))
    finally:
        store.close()
    with pytest.raises(psycopg.OperationalError) as refused:
        psycopg.connect("postgresql://x@127.0.0.1:1/x", connect_timeout=2)
    assert is_outage(refused.value) and not is_outage(ValueError("a bug"))
