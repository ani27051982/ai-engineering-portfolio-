# Author: Animesh Kumar Dubey

"""Against a real Redis: skipped unless REDIS_URL is set.

    REDIS_URL=redis://localhost:6379/5 python -m pytest -m redis

Every test uses its own key prefix (docqa:test:<random>:) and deletes its keys.
"""

import numpy as np
import pytest

from docqa.cache import CachedEmbedder
from docqa.embeddings import HashingEmbedder
from tests.conftest import API_KEY, REDIS_URL, SAMPLE_DIR

pytestmark = [
    pytest.mark.redis,
    pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL is not set"),
]
QUESTION = {"question": "How many days of annual leave do full-time employees get?"}


def upload(client, name: str, data: bytes, key: str = API_KEY):
    return client.post("/documents", files={"file": (name, data)}, headers={"X-API-Key": key})


def test_repeated_question_is_served_from_the_cache(make_client, redis_cache):
    client = make_client(ingest_sample=True, cache=redis_cache)
    first = client.post("/ask", json=QUESTION)
    second = client.post("/ask", json=QUESTION)
    assert first.headers["X-Cache"] == "miss" and second.headers["X-Cache"] == "hit"
    assert first.json() == second.json() and not first.json()["refused"]
    # a different k or mode is a different answer
    assert client.post("/ask", json={**QUESTION, "k": 3}).headers["X-Cache"] == "miss"
    assert client.post("/ask", json={**QUESTION, "mode": "bm25"}).headers["X-Cache"] == "miss"
    keys = list(redis_cache.client.scan_iter(match=redis_cache.prefix + "answer:*"))
    assert len(keys) == 3
    assert 0 < redis_cache.client.ttl(keys[0]) <= redis_cache.answer_ttl_s


def test_a_corpus_change_invalidates_cached_answers(make_client, redis_cache):
    client = make_client(ingest_sample=True, cache=redis_cache)
    revision = redis_cache.corpus_revision()
    assert revision == 5  # one bump per ingested sample document
    client.post("/ask", json=QUESTION)
    assert client.post("/ask", json=QUESTION).headers["X-Cache"] == "hit"
    created = upload(client, "lab.txt", b"Annual leave requests go to the lab manager.")
    assert created.status_code == 201
    assert redis_cache.corpus_revision() == revision + 1
    assert client.post("/ask", json=QUESTION).headers["X-Cache"] == "miss"
    # a duplicate upload changes nothing, so the cache stays valid
    upload(client, "lab-copy.txt", b"Annual leave requests go to the lab manager.")
    assert redis_cache.corpus_revision() == revision + 1
    assert client.post("/ask", json=QUESTION).headers["X-Cache"] == "hit"


def test_query_embeddings_are_cached(redis_cache):
    class CountingEmbedder(HashingEmbedder):
        calls = 0

        def embed(self, texts):
            CountingEmbedder.calls += len(texts)
            return super().embed(texts)

    cached = CachedEmbedder(CountingEmbedder(), redis_cache)
    first = cached.embed(["hotel limit in Paris"])
    second = cached.embed(["hotel limit in Paris", "per diem"])
    assert CountingEmbedder.calls == 2  # the repeated text was not embedded again
    assert np.allclose(first[0], second[0]) and second.dtype == np.float32
    assert redis_cache.stats()["embedding_hits"] == 1
    key = next(redis_cache.client.scan_iter(match=redis_cache.prefix + "emb:*"))
    assert 0 < redis_cache.client.ttl(key) <= redis_cache.embedding_ttl_s


def test_upload_rate_limit_per_api_key(make_client, redis_cache):
    client = make_client(cache=redis_cache, api_key=f"{API_KEY},second-key",
                         upload_rate_limit=3, upload_rate_window_s=60)
    statuses = [upload(client, f"n{i}.txt", f"Note number {i} is here.".encode()).status_code
                for i in range(4)]
    assert statuses == [201, 201, 201, 429]
    limited = upload(client, "n9.txt", b"Note number nine is here.")
    assert limited.status_code == 429
    assert 1 <= int(limited.headers["Retry-After"]) <= 60
    assert limited.headers["X-RateLimit-Remaining"] == "0"
    other = upload(client, "o.txt", b"Another client uploads this.", key="second-key")
    assert other.status_code == 201 and other.headers["X-RateLimit-Remaining"] == "2"
    assert redis_cache.stats()["rate_limited"] == 2
    # the API key itself never reaches Redis, only a hash of it
    assert not any(API_KEY in k.decode() for k in redis_cache.client.scan_iter(
        match=redis_cache.prefix + "*"))


def test_rate_limit_windows_are_fixed_and_expire(redis_cache):
    decisions = [redis_cache.hit_rate_limit("t", "k", 2, 10, now=1000.0 + i) for i in range(3)]
    assert [d.allowed for d in decisions] == [True, True, False]
    assert decisions[2].retry_after_s >= 1
    assert redis_cache.hit_rate_limit("t", "k", 2, 10, now=1010.0).allowed  # next window
    key = redis_cache.key("ratelimit", "t", "k", "100")
    assert 0 < redis_cache.client.pttl(key) <= 10_000


def test_sample_ingest_bumps_once_per_new_document(tmp_path, redis_cache):
    from docqa.service import DocQA
    from tests.conftest import make_settings

    qa = DocQA(make_settings(tmp_path), cache=redis_cache)
    qa.ingest_paths([SAMPLE_DIR])
    qa.ingest_paths([SAMPLE_DIR])  # all skipped
    assert redis_cache.corpus_revision() == 5
