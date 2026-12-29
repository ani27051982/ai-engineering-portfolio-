# Unit tests for citation markers and the checker, the extractive and misattributing stand-in
# generators, and the LLM generator's prompt, JSON schema validation and refusal on bad output.
#
# Author: Animesh Kumar Dubey

import json
from datetime import date

from regrag.citations import MARKER, AnswerSentence, best_quote, check_sentences, overlap
from regrag.generate import (
    ExtractiveGenerator,
    LLMGenerator,
    MisattributingGenerator,
    build_user_prompt,
    parse_model_answer,
)

Q = "How long are complaint files kept after the complaint is closed?"
DAY = date(2026, 12, 1)


class FakeModel:
    name = "fake:model"

    def __init__(self, reply):
        self.reply = reply
        self.calls = []

    def complete(self, system, user):
        self.calls.append((system, user))
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply


def _hits(assistant, q=Q, k=5):
    return assistant.index.search(q, "hybrid", k, DAY)


def test_marker_regex_and_render():
    assert MARKER.fullmatch("[kyc-cdd-policy \u00a73.2]").groups() == ("kyc-cdd-policy", "3.2")
    s = AnswerSentence("Text.", [("a-doc", "1"), ("b-doc", "2.1")])
    assert s.render() == "Text. [a-doc \u00a71][b-doc \u00a72.1]"


def test_overlap_and_quote():
    assert overlap("complaint files kept six years", "Complaint files are kept for six years.") == 1.0
    assert best_quote("six years", "First sentence. Kept for six years.") == "Kept for six years."


def test_checker_flags_each_problem(assistant):
    hits = _hits(assistant)
    top = hits[0].chunk
    good = AnswerSentence(top.text.split(". ")[0] + ".", [(top.doc_id, top.section)])
    no_cite = AnswerSentence("Files are kept.", [])
    not_retrieved = AnswerSentence("Files are kept.", [("kyc-cdd-policy", "9.9")])
    unsupported = AnswerSentence("Bananas are yellow fruit grown in warm places.", [(top.doc_id, top.section)])
    checks = check_sentences([good, no_cite, not_retrieved, unsupported], hits, 0.6)
    assert [c.supported for c in checks] == [True, False, False, False]
    assert [c.issue for c in checks] == [None, "no_citation", "citation_not_retrieved", "not_supported"]


def test_extractive_generator_copies_and_cites(assistant):
    hits = _hits(assistant)[:3]
    gen = ExtractiveGenerator().generate(Q, hits, assistant.index.view(DAY).bm25.idf)
    assert gen.refusal is None and gen.sentences
    assert "six years" in gen.sentences[0].text
    assert gen.sentences[0].markers == [("data-retention-policy", "2.3")]


def test_misattributing_generator_cites_the_top_chunk(assistant):
    hits = _hits(assistant, "What is the time limit for a chargeback and when is provisional credit reversed?")[:3]
    gen = MisattributingGenerator(max_sentences=3).generate(
        "What is the time limit for a chargeback and when is provisional credit reversed?", hits,
        assistant.index.view(DAY).bm25.idf)
    top = (hits[0].chunk.doc_id, hits[0].chunk.section)
    assert all(s.markers == [top] for s in gen.sentences)


def test_extractive_generator_declines_without_overlap(assistant):
    hits = _hits(assistant)[:3]
    gen = ExtractiveGenerator().generate("zebra giraffe", hits, assistant.index.view(DAY).bm25.idf)
    assert gen.refusal == "NO_EVIDENCE"


def test_llm_generator_parses_valid_json(assistant):
    hits = _hits(assistant)[:3]
    reply = json.dumps({"refused": False, "sentences": [
        {"text": "Complaint files are kept for six years after closure.",
         "citations": ["[data-retention-policy \u00a72.3]"]}]})
    model = FakeModel("```json\n" + reply + "\n```")
    gen = LLMGenerator(model).generate(Q, hits, assistant.index.view(DAY).bm25.idf)
    assert gen.refusal is None and gen.sentences[0].markers == [("data-retention-policy", "2.3")]
    system, user = model.calls[0]
    assert "cite at least one source" in system and "[data-retention-policy \u00a72.3]" in user
    assert user == build_user_prompt(Q, hits)


def test_llm_generator_turns_bad_output_into_refusals(assistant):
    from regrag.llm import LLMError

    hits = _hits(assistant)[:3]
    idf = assistant.index.view(DAY).bm25.idf
    for reply, reason in [("not json", "UNSUPPORTED_ANSWER"),
                          (json.dumps({"refused": False, "sentences": [{"text": "x", "citations": ["[bad]"]}]}),
                           "UNSUPPORTED_ANSWER"),
                          (json.dumps({"refused": True, "sentences": []}), "NO_EVIDENCE"),
                          (LLMError("boom"), "UNSUPPORTED_ANSWER")]:
        assert LLMGenerator(FakeModel(reply)).generate(Q, hits, idf).refusal == reason


def test_parse_model_answer_requires_citations():
    import pytest
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        parse_model_answer('{"refused": false, "sentences": [{"text": "x", "citations": []}]}')


def _reply(*sentences):
    return json.dumps({"refused": False, "sentences": [{"text": t, "citations": c} for t, c in sentences]})


def test_checker_names_the_markers_that_support(assistant):
    hits = _hits(assistant)
    top = hits[0].chunk
    good = (top.doc_id, top.section)
    s = AnswerSentence(top.text.split(". ")[0] + ".", [("gdpr-article", "99.9"), good, good])
    (check,) = check_sentences([s], hits, 0.6)
    assert check.supported and check.supporting_markers == [good]


def test_a_model_item_with_two_sentences_is_checked_as_two(assistant):
    hits = _hits(assistant)[:3]
    marker = ["[data-retention-policy \u00a72.3]"]
    text = ("Complaint files are kept for six years after the complaint is closed. "
            "Every client also receives a toaster.")
    gen = LLMGenerator(FakeModel(_reply((text, marker)))).generate(Q, hits, assistant.index.view(DAY).bm25.idf)
    assert [s.text for s in gen.sentences] == ["Complaint files are kept for six years after the complaint is closed.",
                                               "Every client also receives a toaster."]
    assert [c.supported for c in check_sentences(gen.sentences, hits, 0.6)] == [True, False]


def test_citations_inside_the_text_are_removed_whatever_their_form(assistant):
    hits = _hits(assistant)[:3]
    reply = _reply(("Complaint files are kept for six years [GDPR Article \u00a717].",
                    ["[data-retention-policy \u00a72.3]"]))
    gen = LLMGenerator(FakeModel(reply)).generate(Q, hits, assistant.index.view(DAY).bm25.idf)
    assert [s.text for s in gen.sentences] == ["Complaint files are kept for six years."]


def test_model_failures_are_marked_as_such(assistant):
    from regrag.llm import LLMError

    hits = _hits(assistant)[:3]
    idf = assistant.index.view(DAY).bm25.idf
    marker = ["[data-retention-policy \u00a72.3]"]
    for reply, failed in [(LLMError("boom"), True), ("not json", True), ("[" * 200_000, True),
                          (_reply(("a NUL \x00 character", marker)), True),
                          (_reply(("half a pair \ud83d", marker)), True),
                          (_reply(("[data-retention-policy \u00a72.3]", marker)), True),
                          (json.dumps({"refused": True, "sentences": []}), False)]:
        gen = LLMGenerator(FakeModel(reply)).generate(Q, hits, idf)
        assert gen.refusal and gen.failed is failed, str(reply)[:40]
