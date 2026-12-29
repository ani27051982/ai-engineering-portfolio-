# Integration tests against a real PostgreSQL 16 with pgvector: migrations, the corpus round
# trip, SQL ranking (full-text search and HNSW) against the in-process ranking, audit and
# outbox in one transaction, idempotent statistics, uploads, several replicas on one database, a
# database that does not answer and an evaluation on Postgres.
#
# Author: Animesh Kumar Dubey

import json
import socket
import threading
import time
from datetime import date

import psycopg
import pytest

from regrag.assistant import Assistant
from regrag.config import KafkaSettings
from regrag.evaluation import build_eval_assistant, evaluate, load_golden
from regrag.events import answer_event
from regrag.migrate import applied_versions, migrate
from regrag.pgstore import PgStore

from ..conftest import CORPUS, GOLDEN
from .conftest import pg_settings

pytestmark = [pytest.mark.integration, pytest.mark.postgres]


def _assistant(url, schema, **changes) -> Assistant:
    s = pg_settings(url, schema, **changes)
    a = Assistant(s, store=PgStore(s))
    a.bootstrap()
    return a


def test_migrations_apply_once(pg_url, pg_schema):
    first = migrate(pg_url, pg_schema)
    assert [m.version for m in first] == [1, 2, 3]
    assert migrate(pg_url, pg_schema) == []
    assert [v for v, _ in applied_versions(pg_url, pg_schema)] == [1, 2, 3]
    with psycopg.connect(pg_url) as conn:
        idx = {r[0] for r in conn.execute("SELECT indexname FROM pg_indexes WHERE schemaname = %s", (pg_schema,))}
    assert {"chunks_tsv_idx", "chunks_embedding_hnsw_idx", "outbox_pending_idx"} <= idx


def test_corpus_round_trip_and_reload(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    assert a.health()["chunks"] == 71 and a.store.kind == "postgres"
    again = _assistant(pg_url, pg_schema)  # loads from the store, does not re-ingest
    assert again.corpus_version == a.corpus_version
    assert sorted(again.index.chunks) == sorted(a.index.chunks)
    for cid in ("kyc-cdd-policy:3.1:3.2:1", "data-retention-policy:1.0:3:1"):
        assert (again.index.vectors[cid] == a.index.vectors[cid]).all()
    a.store.close()
    again.store.close()


def test_sql_ranking_agrees_with_in_process_ranking(pg_url, pg_schema):
    mem = _assistant(pg_url, pg_schema)
    sql = _assistant(pg_url, pg_schema, search_backend="postgres")
    assert sql.index.backend == "postgres"
    day = date(2026, 12, 1)
    for q in ("How often are high risk customers reviewed?", "chargeback time limit",
              "personal data breach notification"):
        dense_mem = [h.chunk.chunk_id for h in mem.index.search(q, "dense", 5, day)]
        dense_sql = [h.chunk.chunk_id for h in sql.index.search(q, "dense", 5, day)]
        assert dense_sql == dense_mem
        lex = sql.index.search(q, "bm25", 5, day)
        assert lex and lex[0].lexical is not None
    old = sql.index.search("deletion run for expired data", "hybrid", 10, date(2023, 6, 1))
    assert {h.chunk.version for h in old if h.chunk.doc_id == "data-retention-policy"} == {"1.0"}
    res = sql.ask("How often are high risk customers reviewed?")
    assert not res["refused"] and res["citations"][0]["chunk_id"] == "kyc-cdd-policy:3.1:3.2:1"
    mem.store.close()
    sql.store.close()


def test_audit_redacts_and_stats_apply_in_process(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    pii = a.ask("Refund to card 4111 1111 1111 1111 please, how long does it take?")
    ok = a.ask("How long are complaint files kept after the complaint is closed?")
    rec = a.audit(pii["request_id"])
    assert rec["refusal_reason"] == "PII_DETECTED" and "4111" not in rec["question"]
    with psycopg.connect(pg_url) as conn:
        q = conn.execute(f'SELECT question, refused FROM "{pg_schema}".audit_log WHERE request_id = %s',
                         (pii["request_id"],)).fetchone()
        assert "4111" not in q[0] and q[1] is True
        assert conn.execute(f'SELECT count(*) FROM "{pg_schema}".outbox').fetchone()[0] == 0
    stats = {d["doc_id"]: d for d in a.store.doc_stats()}
    assert stats["data-retention-policy"]["answers_citing"] == 1
    assert a.store.refusal_stats() == {"PII_DETECTED": 1}
    assert a.audit(ok["request_id"])["citations"][0]["chunk_id"] == "data-retention-policy:2.0:2.3:1"
    a.store.close()


def test_audit_and_outbox_share_a_transaction(pg_url, pg_schema):
    s = pg_settings(pg_url, pg_schema, kafka=KafkaSettings(bootstrap_servers="unused:9092"))
    store = PgStore(s)
    a = Assistant(s, store=store)
    a.bootstrap()
    corpus_events = store.outbox_pending()
    assert corpus_events == 9  # one corpus.v1 event per document version
    res = a.ask("How often are critical vendors reviewed?")
    rows = store.fetch_outbox(100)
    assert len(rows) == 10 and rows[-1].key == res["request_id"]
    assert rows[-1].payload["event_id"] == "answer:" + res["request_id"]
    # writing the same audit again neither duplicates the row nor the event
    store.record_answer(a.audit(res["request_id"]), answer_event(s.kafka.answers_topic, a.audit(res["request_id"])))
    assert store.outbox_pending() == 10
    store.mark_published([r.id for r in rows])
    assert store.outbox_pending() == 0
    store.close()


def test_stats_are_idempotent(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    payload = {"cited_doc_ids": ["kyc-cdd-policy"], "top_doc_id": "kyc-cdd-policy", "refused": True,
               "refusal_reason": "NO_EVIDENCE"}
    assert a.store.apply_answer_event("evt-1", payload) is True
    assert a.store.apply_answer_event("evt-1", payload) is False
    assert a.store.doc_stats() == [{"doc_id": "kyc-cdd-policy", "answers_citing": 1, "retrieved_top1": 1,
                                    "refusals_top1": 1}]
    a.store.close()


def test_upload_is_stored_and_survives_reload(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    doc = ("---\ndoc_id: sanctions-note\ntitle: Sanctions Screening Note\nversion: 1.0\n"
           "effective_date: 2025-03-01\nowner: MLRO\nsupersedes:\n---\n\n## 1 Scope\n\n"
           "Sanctions screening lists are refreshed every night at 02:00.\n")
    assert a.ingest_text(doc, "sanctions-note.md")["created"]
    assert not a.ingest_text(doc, "sanctions-note.md")["created"]
    b = _assistant(pg_url, pg_schema)
    assert b.health()["chunks"] == 72
    res = b.ask("When are sanctions screening lists refreshed?")
    assert not res["refused"] and res["citations"][0]["doc_id"] == "sanctions-note"
    a.store.close()
    b.store.close()


def test_a_second_replica_sees_an_upload_without_restarting(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    b = _assistant(pg_url, pg_schema)
    doc = ("---\ndoc_id: sanctions-note\ntitle: Sanctions Screening Note\nversion: 1.0\n"
           "effective_date: 2025-03-01\nowner: MLRO\nsupersedes:\n---\n\n## 1 Scope\n\n"
           "Sanctions screening lists are refreshed every night at 02:00.\n")
    assert not b.sync(force=True)
    a.ingest_text(doc, "sanctions-note.md")
    assert b.sync(force=True)
    assert b.health()["chunks"] == 72 and b.corpus_version == a.corpus_version
    a.store.close()
    b.store.close()


def _retention_v2(section: str) -> str:
    """The committed retention policy v2.0, published again with one more section."""
    return (CORPUS / "data-retention-policy-v2.md").read_text(encoding="utf-8") + section


def test_a_ranking_with_chunks_of_another_replicas_upload_loads_them(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    b = _assistant(pg_url, pg_schema, search_backend="postgres")
    b.sync_interval_s = 3600.0  # b does not look at the revision by itself during this test
    b._synced_at = time.monotonic()
    a.ingest_text(_retention_v2("\n## 9 Drone footage\n\nDrone footage of the warehouse is kept for 40 days "
                                "under the retention schedule.\n"), "v2.md")
    res = b.ask("How long is drone footage of the warehouse kept under the retention schedule?")
    assert not res["refused"] and "40 days" in res["answer"]
    assert b.audit(res["request_id"])["corpus_version"] == a.corpus_version
    a.store.close()
    b.store.close()


def test_every_upload_of_another_replica_is_loaded_not_only_the_first(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    b = _assistant(pg_url, pg_schema, search_backend="postgres")
    b.sync_interval_s = 3600.0
    b._synced_at = time.monotonic()
    first = "\n## 9 Drone footage\n\nDrone footage is kept for 40 days.\n"
    second = first + "\n## 10 Satellite images\n\nSatellite images are kept for 50 days.\n"
    for extra, chunk in ((first, "9:1"), (second, "10:1")):
        a.ingest_text(_retention_v2(extra), "v2.md")
        found = [r["chunk_id"] for r in b.search("drone footage satellite images", 10)["results"]]
        assert f"data-retention-policy:2.0:{chunk}" in found
    a.store.close()
    b.store.close()


def test_chunks_that_cannot_be_loaded_are_left_out_of_the_ranking(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    b = _assistant(pg_url, pg_schema, search_backend="postgres")
    b.sync_interval_s = 3600.0
    b._synced_at = time.monotonic()
    a.ingest_text(_retention_v2("\n## 9 Drone footage\n\nDrone footage is kept for 40 days.\n"), "v2.md")
    b.store.load_documents = lambda: ([], {}, None)
    found = [r["chunk_id"] for r in b.search("drone footage retention", 10)["results"]]
    assert found and "data-retention-policy:2.0:9:1" not in found
    a.store.close()
    b.store.close()


def test_a_folder_reindex_keeps_the_uploads_of_every_replica(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    b = _assistant(pg_url, pg_schema)
    v3 = (CORPUS / "data-retention-policy-v2.md").read_text(encoding="utf-8").replace(
        "version: 2.0", "version: 3.0").replace("2025-01-15", "2025-06-01")
    a.ingest_text(v3, "v3.md")
    assert b.ingest_folder()["changed"] == 0
    for replica in (a, b):
        replica.sync(force=True)
        force = {d["version"]: d["in_force"] for d in replica.documents() if d["doc_id"] == "data-retention-policy"}
        assert force == {"1.0": False, "2.0": False, "3.0": True}
    a.store.close()
    b.store.close()


def test_uploads_of_two_replicas_at_once_all_arrive(pg_url, pg_schema):
    replicas = [_assistant(pg_url, pg_schema) for _ in range(2)]
    text = ("---\ndoc_id: note-{n}\ntitle: Note {n}\nversion: 1.0\neffective_date: 2025-03-01\nowner: MLRO\n"
            "supersedes:\n---\n\n## 1 Scope\n\nSanctions lists are refreshed nightly, note {n}.\n")

    def upload(i):
        for n in range(5):
            replicas[i].ingest_text(text.format(n=10 * i + n), "note.md")

    threads = [threading.Thread(target=upload, args=(i,)) for i in (0, 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    for r in replicas:
        r.sync(force=True)
        assert len(r.docs) == 19
    assert replicas[0].corpus_version == replicas[1].corpus_version
    for r in replicas:
        r.store.close()


def test_a_reembedding_that_lost_the_race_writes_nothing(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    docs, vectors, _ = a.store.load_documents()
    before = a.store.corpus_revision()
    a.ingest_text(_retention_v2("\n## 9 Drones\n\nDrone footage is kept for 40 days.\n"), "v2.md")
    assert a.store.replace_corpus(docs, vectors, "other", {}, before) is False
    _, now, embedder = a.store.load_documents()
    assert "data-retention-policy:2.0:9:1" in now and embedder == a.embedder.name
    a.store.close()


def test_a_database_that_does_not_answer_costs_seconds_not_half_a_minute(pg_url, pg_schema):
    a = _assistant(pg_url, pg_schema)
    # a host that accepts connections and never answers, as behind a broken load balancer
    with socket.create_server(("127.0.0.1", 0)) as silent:
        host, port = silent.getsockname()
        a.store.pool.close()
        a.store.pool = type(a.store.pool)(f"postgresql://x:x@{host}:{port}/x", min_size=0, max_size=2, open=True,
                                          timeout=a.store.pool.timeout, kwargs={"connect_timeout": 2})
        t0 = time.monotonic()
        with pytest.raises(psycopg.OperationalError):
            a.ask("How often are critical vendors reviewed?")
        assert time.monotonic() - t0 < 12 and a.ready()[0] is False
        a.store.pool.close(timeout=1)


def test_evaluation_on_postgres(pg_url, pg_schema):
    base = pg_settings(pg_url, pg_schema)
    a = build_eval_assistant(base, "good", backend="postgres")
    report = evaluate(a, load_golden(GOLDEN), profile="good", include_items=False)
    assert report["config"]["search_backend"] == "postgres"
    assert report["retrieval"]["dense"]["recall@5"] > 0.8
    assert report["answers"]["refusal_recall"] > 0.9
    a.store.close()


def test_an_evaluation_never_sees_the_corpus_of_an_earlier_one(pg_url, pg_schema, tmp_path):
    one = tmp_path / "corpus"
    one.mkdir()
    (one / "a.md").write_text((CORPUS / "complaints-handling.md").read_text(encoding="utf-8"), encoding="utf-8")
    for changes in ({}, {"corpus_dir": one}, {"chunk_max_words": 60}):
        base = pg_settings(pg_url, pg_schema, **changes)
        stored = build_eval_assistant(base, "good", backend="postgres")
        fresh = build_eval_assistant(base, "good")
        assert stored.corpus_version == fresh.corpus_version
        assert sorted(stored.index.chunks) == sorted(fresh.index.chunks)
        stored.store.close()


def test_cli_migrate_then_stats(pg_url, pg_schema, monkeypatch, capsys):
    from regrag import cli

    monkeypatch.setenv("DATABASE_URL", pg_url)
    monkeypatch.setenv("DB_SCHEMA", pg_schema)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.delenv("REDIS_URL", raising=False)
    assert cli.main(["migrate"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("applied  001_") and out[-1] == f"schema {pg_schema}: 3 migrations applied, 3 new"
    assert cli.main(["migrate"]) == 0
    assert capsys.readouterr().out.strip() == f"schema {pg_schema}: 3 migrations applied, 0 new"
    assert cli.main(["stats"]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats == {"document_stats": [], "refusal_stats": {}, "outbox_pending": 0}


def test_a_migration_edited_after_it_was_applied_is_refused(pg_url, pg_schema, tmp_path):
    from regrag.migrate import MigrationError

    sql_file = tmp_path / "001_widgets.sql"
    sql_file.write_text("-- widgets\nCREATE TABLE widgets (id integer PRIMARY KEY);\n", encoding="utf-8")
    assert [m.name for m in migrate(pg_url, pg_schema, tmp_path)] == ["widgets"]
    sql_file.write_text("-- widgets\nCREATE TABLE widgets (id bigint PRIMARY KEY);\n", encoding="utf-8")
    with pytest.raises(MigrationError, match="001_widgets changed after it was applied"):
        migrate(pg_url, pg_schema, tmp_path)
