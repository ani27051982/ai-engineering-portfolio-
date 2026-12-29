# Author: Animesh Kumar Dubey

"""BM25, the stand-in embedder, Reciprocal Rank Fusion and the three search modes."""

import math

import numpy as np
import pytest

from docqa.bm25 import BM25
from docqa.embeddings import HashingEmbedder
from docqa.retrieval import rrf_fuse
from docqa.service import DocQA
from tests.conftest import SAMPLE_DIR, make_settings


def test_bm25_matches_hand_computed_score():
    docs = [["cat", "sat"], ["dog", "dog", "barked"], ["cat"]]
    bm = BM25(docs, k1=1.5, b=0.75)
    idf = math.log(1 + (3 - 2 + 0.5) / (2 + 0.5))
    avgdl = 6 / 3
    expected = idf * 1 * 2.5 / (1 + 1.5 * (1 - 0.75 + 0.75 * 1 / avgdl))
    assert bm.scores(["cat"])[2] == pytest.approx(expected)
    assert [i for i, _ in bm.top(["cat"], 5)] == [2, 0]  # shorter document wins
    assert bm.top(["unknown"], 5) == []


def test_bm25_b_zero_disables_length_normalisation():
    bm = BM25([["cat", "a", "b", "c"], ["cat"]], b=0.0)
    s = bm.scores(["cat"])
    assert s[0] == pytest.approx(s[1])


def test_bm25_rejects_bad_parameters():
    with pytest.raises(ValueError):
        BM25([["a"]], b=1.5)


def test_hashing_embedder_is_deterministic_normalised_and_lexical():
    e = HashingEmbedder(dim=256)
    a, b, c = e.embed(["hotel limit per night", "nightly hotel limits", "password length rules"])
    assert np.allclose(e.embed(["hotel limit per night"])[0], a)
    assert np.linalg.norm(a) == pytest.approx(1.0, abs=1e-5)
    assert a @ b > a @ c
    assert e.embed([]).shape == (0, 256)


def test_rrf_fusion_math():
    rankings = {"bm25": [1, 2, 3], "vector": [3, 1]}
    fused = dict(rrf_fuse(rankings, {"bm25": 1.0, "vector": 1.0}, k=60))
    assert fused[1] == pytest.approx(1 / 61 + 1 / 62)
    assert fused[3] == pytest.approx(1 / 63 + 1 / 61)
    assert fused[2] == pytest.approx(1 / 62)
    ranked = rrf_fuse({"bm25": [1, 2, 3], "vector": [3, 1]}, {"bm25": 1.0, "vector": 1.0})
    assert [i for i, _ in ranked] == [1, 3, 2]


def test_rrf_weights_change_the_order():
    ranked = rrf_fuse({"bm25": [1, 2], "vector": [2, 1]}, {"bm25": 1.0, "vector": 3.0})
    assert [i for i, _ in ranked] == [2, 1]


@pytest.mark.parametrize("mode", ["bm25", "vector", "hybrid"])
def test_each_mode_finds_the_right_page(sample_qa, mode):
    hit = sample_qa.search("What is the mileage allowance for a private car?", mode, 3)[0]
    assert (hit.chunk.slug, hit.chunk.page) == ("travel-expense-policy", 2)


def test_hybrid_hits_carry_both_retriever_scores(sample_qa):
    hits = sample_qa.search("minimum password length", "hybrid", 5)
    top = hits[0]
    assert top.bm25 is not None and top.vector is not None
    k = sample_qa.settings.rrf_k
    assert top.score == pytest.approx(1 / (k + top.bm25.rank) + 1 / (k + top.vector.rank))
    assert [h.score for h in hits] == sorted((h.score for h in hits), reverse=True)


def test_search_rejects_unknown_mode_and_handles_empty_store(qa):
    assert qa.search("anything", "hybrid", 5) == []
    with pytest.raises(ValueError):
        qa.search("anything", "fuzzy", 5)


class TinyEmbedder(HashingEmbedder):
    def __init__(self) -> None:
        super().__init__(dim=64)
        self.name = "tiny-test-embedder"


def test_store_is_reembedded_when_the_embedder_changes(tmp_path):
    settings = make_settings(tmp_path)
    first = DocQA(settings)
    first.ingest_bytes((SAMPLE_DIR / "office-guide.md").read_bytes(), "office-guide.md")
    second = DocQA(settings, embedder=TinyEmbedder())
    assert second.store.embedder_name() == "tiny-test-embedder"
    _, matrix = second.store.load_chunks()
    assert matrix.shape[1] == 64
    assert second.search("visitor registration", "vector", 1)


@pytest.mark.parametrize("mode", ["bm25", "vector", "hybrid"])
def test_a_question_without_a_word_finds_nothing(sample_qa, mode):
    assert sample_qa.search("??? !!!", mode, 5) == []


def test_a_passage_without_a_word_is_never_a_neighbour(qa):
    qa.ingest_bytes(b"*** --- ***", "rule.txt")
    qa.ingest_bytes(b"The office opens at seven.", "office.txt")
    assert [h.chunk.slug for h in qa.search("office", "vector", 5)] == ["office"]
