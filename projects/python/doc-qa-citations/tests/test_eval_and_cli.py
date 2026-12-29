# Author: Animesh Kumar Dubey

"""Evaluation metrics, the eval runner on the sample set, and the CLI."""

import json

import pytest

from docqa.cli import main
from docqa.evaluation import evaluate, load_queries, ndcg_at_k, recall_at_k, reciprocal_rank
from tests.conftest import QUERIES, SAMPLE_DIR

REL = frozenset({("a", 1), ("b", 2)})
RANKED = [("x", 1), ("a", 1), ("y", 1), ("b", 2)]


def test_recall_mrr_and_ndcg_by_hand():
    assert recall_at_k(RANKED, REL, 1) == 0.0
    assert recall_at_k(RANKED, REL, 2) == 0.5
    assert recall_at_k(RANKED, REL, 4) == 1.0
    assert reciprocal_rank(RANKED, REL, 10) == 0.5
    assert reciprocal_rank(RANKED, REL, 1) == 0.0
    import math

    dcg = 1 / math.log2(3) + 1 / math.log2(5)
    idcg = 1 + 1 / math.log2(3)
    assert ndcg_at_k(RANKED, REL, 5) == pytest.approx(dcg / idcg)
    assert ndcg_at_k([("a", 1), ("b", 2)], REL, 5) == pytest.approx(1.0)


def test_query_set_is_well_formed():
    queries = load_queries(QUERIES)
    assert 25 <= len(queries) <= 40
    assert len({q.id for q in queries}) == len(queries)
    assert sum(not q.answerable for q in queries) >= 5
    slugs = {p.stem for p in SAMPLE_DIR.iterdir() if p.suffix in {".pdf", ".md"}}
    assert {slug for q in queries for slug, _ in q.relevant} <= slugs


def test_eval_report_on_sample(sample_qa):
    report = evaluate(sample_qa, load_queries(QUERIES))
    assert set(report["retrieval"]) == {"bm25", "vector", "hybrid"}
    for metrics in report["retrieval"].values():
        assert all(0.0 <= v <= 1.0 for v in metrics.values())
        assert metrics["recall@5"] >= metrics["recall@1"]
    # the table in the README; a changed splitter, tokenizer or ranking shows here
    table = {mode: [round(m[k], 3) for k in ("recall@1", "recall@3", "recall@5", "mrr@10",
                                             "ndcg@5")]
             for mode, m in report["retrieval"].items()}
    assert table["bm25"] == table["hybrid"] == pytest.approx([0.984, 1, 1, 1, 0.998], abs=1e-3)
    assert table["vector"] == pytest.approx([0.938, 0.984, 1, 0.964, 0.974], abs=1e-3)
    answers = report["answers"]
    assert answers["answered"] == 26
    assert answers["citation_page_precision"] == pytest.approx(0.964, abs=1e-3)
    assert answers["answers_citing_a_relevant_page"] == pytest.approx(0.812, abs=1e-3)
    assert answers["citation_validity"] == 1.0  # the stand-in only emits valid citations
    assert answers["refused_unanswerable"] == report["unanswerable"]
    assert len(report["details"]) == report["queries"]
    assert [row["min_support"] for row in report["support_sweep"]][:2] == [0.3, 0.35]


def test_cli_ingest_search_ask_and_eval(tmp_path, capsys, monkeypatch):
    for var in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "LLM_PROVIDER", "EMBEDDINGS_PROVIDER"):
        monkeypatch.delenv(var, raising=False)
    db = str(tmp_path / "cli.db")
    assert main(["--db", db, "ingest", str(SAMPLE_DIR)]) == 0
    out = capsys.readouterr().out
    assert out.count("added") == 5 and "store: 5 documents" in out

    assert main(["--db", db, "ingest", str(SAMPLE_DIR / "office-guide.md")]) == 0
    assert capsys.readouterr().out.startswith("skipped")

    assert main(["--db", db, "search", "visitor registration", "--k", "1"]) == 0
    assert "Alder Falls Office Guide, page 1" in capsys.readouterr().out

    assert main(["--db", db, "ask", "How much is the home office allowance?", "--json"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert "400 EUR" in body["answer"] and body["citations"][0]["page"] == 2

    out_file = tmp_path / "eval.json"
    assert main(["--db", db, "eval", "--queries", str(QUERIES), "--out", str(out_file)]) == 0
    assert "| hybrid |" in capsys.readouterr().out
    assert json.loads(out_file.read_text())["queries"] == len(load_queries(QUERIES))


def test_cli_eval_on_empty_store_explains(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    assert main(["--db", str(tmp_path / "empty.db"), "eval"]) == 1
    assert "make ingest-sample" in capsys.readouterr().err
