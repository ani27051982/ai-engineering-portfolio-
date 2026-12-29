# Tests for the pure view helpers on captured API bodies.
#
# Author: Animesh Kumar Dubey

from rag_ui import views


def test_refusal_labels_and_chips(bodies):
    assert "professional advice" in views.refusal_label("REQUIRES_PROFESSIONAL_ADVICE")
    assert views.refusal_label(None) == ""
    cit = bodies["ask_answered"]["citations"][0]
    assert views.chip_label(cit) == "kyc-cdd-policy \u00a73.2 (v3.1)"


def test_sentence_and_retrieval_rows(bodies):
    rows = views.sentence_rows(bodies["ask_answered"])
    assert rows and rows[0]["supported"] and rows[0]["sentence"].startswith("High risk customers")
    r = views.retrieval_rows(bodies["ask_answered"])
    assert r[0]["chunk"] == "kyc-cdd-policy:3.1:3.2:1" and r[0]["bm25 rank"] is not None


def test_answer_notes_say_what_the_reader_should_know(bodies):
    answer = bodies["ask_answered"]
    assert views.answer_notes(answer) == []
    answer |= {"removed_sentences": 1, "citation_check": False, "ranking_note": "ranked by keywords only"}
    assert views.answer_notes(answer) == [
        "1 sentence removed by the citation check.",
        "The citation check is off: sentences and citations are shown as generated.",
        "ranked by keywords only",
    ]
    assert views.answer_notes({"removed_sentences": 2}) == ["2 sentences removed by the citation check."]


def test_rank_comparison_covers_all_retrievers(bodies):
    rows = views.rank_comparison(bodies["search_hybrid"], bodies["search_bm25"], bodies["search_dense"])
    chunks = {r["chunk"] for r in rows}
    for mode in ("hybrid", "bm25", "dense"):
        assert {x["chunk_id"] for x in bodies[f"search_{mode}"]["results"]} <= chunks
    assert rows[0]["fused"] == 1


def test_report_tables(bodies):
    report = bodies["eval_good"]
    table = views.retrieval_table(report)
    assert [r["mode"] for r in table] == ["hybrid", "bm25", "dense"] and "recall@5" in table[0]
    assert views.best_mode(report) in ("hybrid", "bm25", "dense")
    counts = views.outcome_counts(report)
    assert sum(counts.values()) == 79
    assert len(views.outcome_rows(report, "false_refusal")) == counts.get("false_refusal", 0)
