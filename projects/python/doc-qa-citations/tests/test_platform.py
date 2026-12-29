# Author: Animesh Kumar Dubey

"""Offline checks of the PostgreSQL and Redis code paths that need neither service."""

import pytest

from docqa.answer import AnswerResult
from docqa.cache import RedisCache, normalize_question
from docqa.config import Settings
from docqa.events.analytics import question_event
from docqa.migrate import MigrationError, check_schema_name, discover
from docqa.pgstore import chunk_terms, tsquery_any
from docqa.retrieval import IN_PROCESS_MODES, MODES
from docqa.text import tokenize
from tests.conftest import API_KEY

QUESTION = {"question": "How many days of annual leave do full-time employees get?"}


def test_migration_files_are_numbered_and_checksummed(tmp_path):
    migrations = discover()
    assert [(m.version, m.name) for m in migrations] == [(1, "documents_and_chunks"),
                                                         (2, "question_events"),
                                                         (3, "text_version")]
    assert all(len(m.checksum) == 64 for m in migrations)
    assert "USING hnsw (embedding vector_cosine_ops)" in migrations[0].sql
    (tmp_path / "1_bad.sql").write_text("SELECT 1;")
    with pytest.raises(MigrationError, match="NNN_name.sql"):
        discover(tmp_path)


@pytest.mark.parametrize("schema", ["Public", "a-b", "x; DROP TABLE documents", ""])
def test_schema_names_are_checked(schema):
    with pytest.raises(MigrationError):
        check_schema_name(schema)


def test_tsquery_is_a_disjunction_of_plain_words():
    assert tsquery_any("Hotel limit: Paris & (London)!") == "hotel | limit | london | paris"
    assert tsquery_any("!!! ???") is None
    assert tsquery_any("a:* | b <-> c") == "a | b | c"  # operators never get through
    assert tsquery_any("Größe: कितने & दिन!") == "größe | कितने | दिन"


def test_chunk_terms_use_the_bm25_tokenizer():
    terms = chunk_terms("Travel Policy", "Hotels in Paris: 180 euros per night.")
    assert terms == sorted(set(tokenize("Travel Policy Hotels in Paris: 180 euros per night.")))


def test_pg_modes_need_postgres(make_client):
    with pytest.raises(ValueError, match="needs DATABASE_URL"):
        Settings(ask_mode="pg").resolved_ask_mode()
    assert Settings().resolved_ask_mode() == "hybrid"
    assert Settings(database_url="postgresql://x/y").resolved_ask_mode() == "pg"
    client = make_client(ingest_sample=True)
    assert client.post("/search", json={"query": "hotel", "mode": "pg"}).status_code == 400
    assert client.post("/ask", json={**QUESTION, "mode": "pg-fts"}).status_code == 400
    assert set(IN_PROCESS_MODES) < set(MODES)


def test_several_api_keys_and_liveness(make_client):
    client = make_client(api_key=f"{API_KEY}, second-key")
    for key in (API_KEY, "second-key"):
        response = client.post("/documents", files={"file": (f"{key}.txt", f"From {key}.".encode())},
                               headers={"X-API-Key": key})
        assert response.status_code == 201
        assert "X-RateLimit-Limit" not in response.headers  # no Redis, no limit
    assert client.post("/documents", files={"file": ("x.txt", b"x")},
                       headers={"X-API-Key": "third"}).status_code == 401
    assert client.get("/livez").json() == {"status": "ok"}
    health = client.get("/health").json()
    assert health["store"] == "sqlite" and health["cache"] is None


def test_redis_down_means_no_cache_and_no_limit(make_client):
    cache = RedisCache.from_url("redis://127.0.0.1:1/0", prefix="docqa:down:", timeout_s=0.2)
    client = make_client(ingest_sample=True, cache=cache, upload_rate_limit=1)
    for _ in range(2):
        response = client.post("/ask", json=QUESTION)
        assert response.status_code == 200 and response.headers["X-Cache"] == "miss"
        assert not response.json()["refused"]
    for i in range(2):  # fail open: the limit of 1 is not enforced without Redis
        assert client.post("/documents", files={"file": (f"{i}.txt", f"Text {i} here.".encode())},
                           headers={"X-API-Key": API_KEY}).status_code == 201
    health = client.get("/health").json()
    assert health["cache"]["redis"] is False and health["cache"]["errors"] >= 4


def test_answer_keys_depend_on_question_k_mode_and_revision():
    cache = RedisCache.from_url("redis://127.0.0.1:1/0", prefix="p:")
    base = cache.answer_key("What is  the LIMIT?", 5, "pg", 7)
    assert base == cache.answer_key("what is the limit?", 5, "pg", 7)  # normalised
    assert base.startswith("p:answer:")
    for other in (("What is the limit?", 3, "pg", 7), ("What is the limit?", 5, "hybrid", 7),
                  ("What is the limit?", 5, "pg", 8), ("What is the cap?", 5, "pg", 7)):
        assert cache.answer_key(*other) != base
    assert normalize_question("  A\tB  ") == "a b"


def test_question_event_from_a_cached_body(sample_qa):
    body = sample_qa.ask(QUESTION["question"]).to_dict()
    event = question_event(body, 1.5, cache_hit=True)
    assert event["mode"] == "hybrid" and event["cache_hit"] is True
    same = question_event(sample_qa.ask(QUESTION["question"]), 1.5)
    assert same["top_source"] == event["top_source"] and "cache_hit" not in same
    assert isinstance(sample_qa.ask(QUESTION["question"]), AnswerResult)
