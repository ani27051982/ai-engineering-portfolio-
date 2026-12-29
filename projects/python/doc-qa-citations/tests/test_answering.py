# Author: Animesh Kumar Dubey

"""Citation parsing and checking, refusals, the extractive stand-in and the LLM path."""

from dataclasses import replace

import pytest

from docqa.answer import NOT_FOUND, SYSTEM_PROMPT, LLMAnswerer, parse_answer, postprocess
from docqa.llm import LLMError
from docqa.retrieval import Hit
from docqa.service import DocQA
from docqa.store import ChunkRow


def hit(n: int, title: str = "Guide", page: int = 1, text: str = "Some text.") -> Hit:
    return Hit(ChunkRow(n, f"doc{n}", "guide", title, page, 0, len(text), text), 0.1)


SOURCES = [
    hit(1, "Handbook", 3, "Full-time employees receive 27 days of leave. Leave is booked in HR."),
    hit(2, "Travel Policy", 2, "Hotels are reimbursed up to 160 EUR per night."),
]


def test_parse_answer_handles_citation_styles():
    raw = "Leave is 27 days [1]. Hotels cap at 160 EUR. [2] Both apply [1, 2][2]."
    parsed = parse_answer(raw, 2)
    assert [(s.text, s.citations, s.valid) for s in parsed] == [
        ("Leave is 27 days.", [1], True),
        ("Hotels cap at 160 EUR.", [2], True),
        ("Both apply.", [1, 2], True),
    ]


def test_uncited_and_out_of_range_sentences_are_flagged():
    parsed = parse_answer("Leave is 27 days [1]. It is generous. Bonus is 5000 EUR [7].", 2)
    assert [s.issue for s in parsed] == [None, "no citation", "cites unknown source 7"]


def test_drop_policy_removes_unsupported_sentences_and_maps_citations():
    result = postprocess("q", "Leave is 27 days [1]. It is generous. Bonus is 5000 EUR [7].",
                         SOURCES, support=0.9, generator="test")
    assert not result.refused
    assert result.answer == "Leave is 27 days [1]."
    assert [s.text for s in result.dropped] == ["It is generous.", "Bonus is 5000 EUR."]
    (citation,) = result.citations
    assert (citation.n, citation.title, citation.page) == (1, "Handbook", 3)
    assert citation.snippet == "Full-time employees receive 27 days of leave."


def test_flag_policy_keeps_sentences_with_their_issue():
    result = postprocess("q", "Leave is 27 days [1]. It is generous.", SOURCES, support=0.9,
                         generator="test", policy="flag")
    assert [s.valid for s in result.sentences] == [True, False]
    assert result.answer == "Leave is 27 days [1]. It is generous."


def test_answer_without_any_valid_citation_becomes_a_refusal():
    result = postprocess("q", "Leave is 27 days. Hotels are fine [9].", SOURCES, support=0.9,
                         generator="test")
    assert result.refused and result.answer == NOT_FOUND
    assert len(result.dropped) == 2


def test_model_not_found_reply_is_a_refusal():
    result = postprocess("q", "Not found in the documents.", SOURCES, support=0.9, generator="t")
    assert result.refused and result.citations == []


def test_extractive_stand_in_cites_the_right_page(sample_qa):
    result = sample_qa.ask("How long is parental leave for the primary caregiver?")
    assert not result.refused
    assert "16 weeks" in result.answer
    assert all(s.valid for s in result.sentences)
    assert ("Employee Handbook", 3) in {(c.title, c.page) for c in result.citations}


def test_unsupported_question_is_refused_before_generation(sample_qa):
    result = sample_qa.ask("Which airline gives the company a corporate discount?")
    assert result.refused
    assert "below MIN_SUPPORT" in result.reason
    assert result.support < sample_qa.settings.min_support


def test_empty_store_refuses(qa):
    result = qa.ask("How many leave days?")
    assert result.refused and result.reason == "no documents ingested"


class FakeChat:
    name = "fake-chat"

    def __init__(self, reply: str) -> None:
        self.reply = reply
        self.calls: list[tuple[str, str]] = []

    def complete(self, system: str, user: str) -> str:
        self.calls.append((system, user))
        return self.reply


def test_llm_answerer_gets_numbered_sources_and_output_is_checked(sample_qa):
    chat = FakeChat("Employees get 27 days of annual leave [1]. Also free lunch [12].")
    qa = DocQA(sample_qa.settings, store=sample_qa.store, embedder=sample_qa.embedder,
               answerer=LLMAnswerer(chat))
    result = qa.ask("How many days of annual leave do full-time employees get?", k=3)
    system, user = chat.calls[0]
    assert system == SYSTEM_PROMPT and "[n]" not in system
    assert user.startswith("Sources:\n\n[1] Employee Handbook, page 3")
    assert "[3] " in user and "[4] " not in user
    assert user.rstrip().endswith("Answer:")
    assert result.answer == "Employees get 27 days of annual leave [1]."
    assert result.dropped[0].issue == "cites unknown source 12"
    assert result.generator == "fake-chat"


def test_support_threshold_is_configurable(sample_qa):
    strict = DocQA(replace(sample_qa.settings, min_support=1.01), store=sample_qa.store,
                   embedder=sample_qa.embedder)
    assert strict.ask("How long is parental leave for the primary caregiver?").refused


@pytest.mark.parametrize("policy", ["drop", "flag"])
def test_both_policies_accept_fully_cited_answers(policy):
    result = postprocess("q", "Hotels cap at 160 EUR [2].", SOURCES, support=1.0,
                         generator="t", policy=policy)
    assert result.citations[0].title == "Travel Policy" and not result.refused


def test_extracted_list_item_keeps_its_lead_in(sample_qa):
    result = sample_qa.ask("Is lightning damage covered by the warranty?")
    assert result.answer.startswith("The warranty does not cover: damage caused by lightning")
    assert (result.citations[0].title, result.citations[0].page) == ("Product Warranty Guide", 2)


def test_an_uncited_sentence_cannot_hide_behind_an_abbreviation_like_word():
    result = postprocess("q", "The bonus is 5000 EUR under the new terms. Leave is 27 days [1].",
                         SOURCES, support=0.9, generator="test")
    assert result.answer == "Leave is 27 days [1]."
    assert [s.text for s in result.dropped] == ["The bonus is 5000 EUR under the new terms."]


def test_every_list_item_has_to_cite_for_itself():
    parsed = parse_answer("- Leave is 27 days [1]\n- Lunch is free\n2. Hotels cap\n"
                          "   at 160 EUR [2]", 2)
    assert [(s.text, s.citations, s.valid) for s in parsed] == [
        ("Leave is 27 days", [1], True),
        ("Lunch is free", [], False),
        ("Hotels cap at 160 EUR", [2], True),
    ]


def test_question_and_answer_in_another_script(qa):
    qa.ingest_bytes("Die Größe beträgt genau zwölf Meter.".encode(), "masse.txt")
    qa.ingest_bytes("कर्मचारियों को हर साल 27 दिन की छुट्टी मिलती है।".encode(), "leave.txt")
    result = qa.ask("Beträgt die Größe zwölf Meter?")
    assert result.answer == "Die Größe beträgt genau zwölf Meter [1]."
    result = qa.ask("हर साल कितने दिन की छुट्टी मिलती है?")
    assert not result.refused and "27 दिन" in result.answer and result.citations[0].page == 1


def test_a_failing_model_is_an_error_and_not_a_refusal(sample_qa):
    class DownChat(FakeChat):
        def complete(self, system, user):
            raise LLMError("OpenAI returned HTTP 401: Incorrect API key provided: sk-abc")

    qa = DocQA(sample_qa.settings, store=sample_qa.store, embedder=sample_qa.embedder,
               answerer=LLMAnswerer(DownChat("")))
    with pytest.raises(LLMError):
        qa.ask("How many days of annual leave do full-time employees get?")
