# Unit tests for BM25, the evidence support score, the hashing stand-in embedder (pinned FNV-1a
# values shared with the Java build), Reciprocal Rank Fusion and as-of filtering.
#
# Author: Animesh Kumar Dubey

from datetime import date

import numpy as np
import pytest

from regrag.bm25 import BM25Index
from regrag.embeddings import HashingEmbedder, fnv1a_32
from regrag.retrieval import rrf_fuse


def test_fnv1a_reference_values():
    # published FNV-1a 32 bit test vectors; the Java build asserts the same numbers
    assert fnv1a_32(b"") == 0x811C9DC5
    assert fnv1a_32(b"a") == 0xE40C292C
    assert fnv1a_32(b"foobar") == 0xBF9CF968


def test_hashing_embedder_is_normalised_and_deterministic():
    e = HashingEmbedder(384)
    m = e.embed(["customer due diligence", "customer due diligence", ""])
    assert m.shape == (3, 384) and m.dtype == np.float32
    assert np.allclose(np.linalg.norm(m[0]), 1.0) and np.array_equal(m[0], m[1])
    assert not m[2].any()
    # trigrams give related word forms some similarity
    a, b, c = e.embed(["notify", "notification", "chargeback"])
    assert float(a @ b) > float(a @ c)


def test_bm25_scores_and_tie_break():
    idx = BM25Index(["b", "a", "c"], [["refund", "card"], ["refund", "card"], ["complaint"]])
    ranked = idx.search(["refund"], 10)
    assert [cid for cid, _ in ranked] == ["a", "b"]  # equal scores: chunk id ascending
    assert idx.idf("refund") == pytest.approx(np.log(1 + (3 - 2 + 0.5) / (2 + 0.5)))
    assert idx.search(["unknown"], 10) == []


def test_support_ignores_question_words_and_weighs_missing_terms():
    idx = BM25Index(["x", "y"], [["complaint", "file", "kept"], ["card", "refund"]])
    assert idx.support(["long", "complaint", "file", "kept"], {"complaint", "file", "kept"}) == 1.0
    assert idx.support(["complaint", "zebra"], {"complaint"}) < 0.5
    assert idx.support([], {"a"}) == 0.0


def test_rrf_fuses_by_rank_not_score():
    fused = rrf_fuse({"lexical": [("a", 100.0), ("b", 1.0)], "dense": [("b", 0.9), ("c", 0.8)]}, k=60)
    ids = [cid for cid, _, _ in fused]
    assert ids[0] == "b"  # rank 2 + rank 1 beats rank 1 alone
    assert fused[0][1] == pytest.approx(1 / 62 + 1 / 61)
    assert set(fused[0][2]) == {"lexical", "dense"} and set(ids) == {"a", "b", "c"}


def test_search_modes_and_scores(assistant):
    day = date(2026, 12, 1)
    for mode in ("bm25", "dense", "hybrid"):
        hits = assistant.index.search("How often are high risk customers reviewed?", mode, 3, day)
        assert hits[0].chunk.chunk_id == "kyc-cdd-policy:3.1:3.2:1"
        assert [h.rank for h in hits] == [1, 2, 3]
    hybrid = assistant.index.search("chargeback time limit", "hybrid", 5, day)
    assert all(h.lexical or h.dense for h in hybrid)
    with pytest.raises(ValueError):
        assistant.index.search("x", "fuzzy", 3, day)


def test_superseded_version_only_with_a_historical_date(assistant):
    q = "How often does the deletion run for expired data take place?"
    now = assistant.index.search(q, "hybrid", 10, date(2026, 1, 1))
    then = assistant.index.search(q, "hybrid", 10, date(2023, 6, 1))
    assert {h.chunk.version for h in now if h.chunk.doc_id == "data-retention-policy"} == {"2.0"}
    assert {h.chunk.version for h in then if h.chunk.doc_id == "data-retention-policy"} == {"1.0"}
