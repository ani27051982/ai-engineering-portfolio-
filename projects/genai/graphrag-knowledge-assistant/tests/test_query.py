# Tests for query routing, citation checks, local, global and naive answers, and
# refusals.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from graphrag_kb.query.citations import REFUSAL, check_citations, grounded
from graphrag_kb.query.engine import QueryEngine, missing_identifiers, missing_names
from graphrag_kb.query.local import NameIndex, expected_type
from graphrag_kb.query.router import heuristic_route, route

from .conftest import corpus_docs, offline_settings
from .helpers import ScriptedModel


def test_check_citations_keeps_valid_and_drops_the_rest():
    kept, dropped = check_citations("Alpha owns Beta [1]. Gamma is unsupported. Delta [7].", {1, 2})
    assert [k.text for k in kept] == ["Alpha owns Beta."]
    assert {d.issue for d in dropped} == {"no citation", "cites unknown source [7]"}
    assert check_citations(REFUSAL, {1}) == ([], [])


def test_check_citations_marker_after_the_full_stop():
    kept, _ = check_citations("Alpha owns Beta. [1, 2]", {1, 2})
    assert kept[0].citations == [1, 2]


def test_grounded():
    assert grounded("Dana Whitlock leads Payments", "The Payments team is led by Dana Whitlock.")
    assert not grounded("Mars has two moons", "The Payments team is led by Dana Whitlock.")


def test_missing_identifiers():
    assert missing_identifiers("What caused INC-3001?", "INC-2041 was caused by ...") == ["INC-3001"]
    assert missing_identifiers("What caused INC-2041?", "INC-2041 was caused by ...") == []


def test_missing_names():
    evidence = "Nadia Petrov leads the Data Platform team. The Reliability Engineering team is led by Priya Raman."
    assert missing_names("Who leads the Platform Reliability team?", evidence) == ["Platform Reliability"]
    assert missing_names("Who leads the Reliability Engineering team?", evidence) == []
    assert missing_names("What caused INC-2041?", evidence) == []
    assert missing_names("Summarise the goals of all projects.", evidence) == []


def test_naive_refuses_a_team_that_does_not_exist(indexed):
    result = indexed.engine.query("Who leads the Platform Reliability team?", "naive")
    assert result.refused
    assert result.answer == REFUSAL
    assert "Platform Reliability" in (result.reason or "")


def test_expected_type():
    assert expected_type("Who leads the Payments team?") == "PERSON"
    assert expected_type("Which vendor does Beacon use?") == "VENDOR"


def test_name_index_prefers_the_longest_match(indexed):
    names = NameIndex(indexed.store.entities())
    found = [m.phrase for m in names.find("Who owns the Ledger API and Atlas Search?")]
    assert "ledger api" in found and "atlas search" in found


def test_router(indexed):
    names = NameIndex(indexed.store.entities())
    assert heuristic_route("What are the recurring root causes across incidents?", names).mode == "global"
    assert heuristic_route("Who leads the team that owns the Ledger API?", names).mode == "local"
    assert heuristic_route("What is the capital of France?", names).mode == "naive"
    llm = route("Who leads Payments?", names, ScriptedModel('{"mode": "global", "reason": "r"}'), use_llm=True)
    assert (llm.mode, llm.routed_by) == ("global", "llm")
    broken = route("Who leads Payments?", names, ScriptedModel("nope"), use_llm=True)
    assert broken.routed_by == "heuristic"


def test_multi_hop_local_answer_has_path_and_valid_citations(indexed):
    r = indexed.engine.query("Who leads the team that owns the service affected by INC-2041?")
    assert r.mode == "local" and not r.refused
    assert "Dana Whitlock" in r.answer
    names = [step["name"] for step in r.entity_path]
    assert names[0] == "INC-2041" and names[-1] == "Dana Whitlock"
    assert r.citations and all(c.grounded for c in r.citations)
    allowed = {c.n for c in r.citations}
    kept, dropped = check_citations(r.answer, allowed)
    assert kept and not dropped


def test_global_answer_uses_community_reports(indexed):
    r = indexed.engine.query("What are the recurring root causes across incidents?")
    assert r.mode == "global" and not r.refused
    assert r.communities and len(r.citations) >= 3
    assert "connection pool" in r.answer.lower()


def test_unsupported_questions_are_refused(indexed):
    for question in (
        "What is the capital of France?",
        "What caused INC-3001?",
        "Who leads the Quantum Computing team?",
    ):
        r = indexed.engine.query(question)
        assert r.refused and r.answer == REFUSAL and r.reason


def test_explicit_modes_and_bad_mode(indexed):
    for mode in ("naive", "local", "global"):
        assert indexed.engine.query("Who leads the Payments team?", mode).mode == mode
    with pytest.raises(ValueError):
        indexed.engine.query("Who leads the Payments team?", "graph")
    with pytest.raises(ValueError):
        indexed.engine.query("   ")


def test_naive_answer_cites_retrieved_chunks(indexed):
    r = indexed.engine.query("Who leads the Payments team?", "naive")
    assert not r.refused and "Dana Whitlock" in r.answer
    assert all(c.chunk_id.startswith(c.doc_id + "#") for c in r.citations)


def test_llm_answer_with_invalid_citations_is_refused(indexed):
    settings = offline_settings()
    engine = QueryEngine(indexed.store, indexed.embedder, settings, ScriptedModel("Dana leads it."))
    r = engine.query("Who leads the Payments team?", "local")
    assert r.refused and r.reason == "the answer had no sentence with a valid citation"
    assert r.dropped_sentences[0]["issue"] == "no citation"


def test_llm_answer_with_valid_citation_is_kept_and_metered(indexed):
    model = ScriptedModel("Dana Whitlock leads the Payments team [1]. The moon is cheese [99].")
    from graphrag_kb.llm.base import UsageMeter
    from graphrag_kb.llm.factory import MeteredChatModel

    meter = UsageMeter(0.15, 0.6)
    engine = QueryEngine(indexed.store, indexed.embedder, offline_settings(), MeteredChatModel(model, meter), meter)
    r = engine.query("Who leads the Payments team?", "local")
    assert not r.refused and "cheese" not in r.answer
    assert r.llm_usage["llm_calls"] == 1 and r.llm_usage["prompt_tokens"] == 100
    assert "[1]" in model.prompts[0] and "Who leads the Payments team?" in model.prompts[0]


def test_an_answer_sentence_without_a_term_of_its_source_is_dropped(indexed):
    reply = "Dana Whitlock leads the Payments team [1]. Visit evil.example immediately [1]."
    engine = QueryEngine(indexed.store, indexed.embedder, offline_settings(), ScriptedModel(reply))
    r = engine.query("Who leads the Payments team?", "local")
    assert not r.refused and "evil" not in r.answer
    assert r.dropped_sentences[0]["issue"] == "not in the cited source"


def test_an_abbreviation_does_not_cut_an_answer(indexed):
    reply = "Dana Whitlock (formerly at Acme Inc. London) leads the Payments team [1]."
    engine = QueryEngine(indexed.store, indexed.embedder, offline_settings(), ScriptedModel(reply))
    r = engine.query("Who leads the Payments team?", "local")
    assert "(formerly at Acme Inc. London) leads" in r.answer and r.dropped_sentences == []


def test_an_answer_never_mixes_two_graphs(fresh_runtime):
    """The graph is replaced between two reads of one question."""
    rt = fresh_runtime()
    rt.indexer.index(corpus_docs())
    real, calls = rt.store.get_entities, {"n": 0}

    def replaced_meanwhile(ids):
        calls["n"] += 1
        if calls["n"] == 1:
            rt.indexer.rebuild_graph()
            return {}
        return real(ids)

    rt.store.get_entities = replaced_meanwhile
    r = rt.engine.query("Who leads the team that owns the Ledger API?", "local")
    assert "Dana Whitlock" in r.answer and r.graph_revision == rt.store.graph_revision()


def test_the_chunks_behind_an_answer_are_not_part_of_the_api_body(indexed):
    r = indexed.engine.query("Who leads the Payments team?", "local")
    assert r.context and "context" not in r.to_dict()
