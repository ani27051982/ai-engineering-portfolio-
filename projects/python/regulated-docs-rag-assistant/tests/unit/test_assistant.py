# Unit tests for the ask pipeline: every refusal reason, the citation check removing an
# unsupported sentence, as-of answers from a superseded version, audit records without
# personal data, uploads, the in-process statistics and the answer cache.
#
# Author: Animesh Kumar Dubey

import pytest

from regrag.assistant import REFUSAL_TEXT, Assistant, AssistantError
from regrag.citations import AnswerSentence
from regrag.generate import Generated
from regrag.store import MemoryStore

from ..conftest import offline_settings
from .test_cache_and_metrics import FakeRedis


def test_answer_with_citation(assistant):
    res = assistant.ask("How long are complaint files kept after the complaint is closed?")
    assert not res["refused"] and res["refusal_reason"] is None
    assert "six years" in res["answer"] and res["answer"].endswith("[data-retention-policy \u00a72.3]")
    c = res["citations"][0]
    assert (c["doc_id"], c["version"], c["section"], c["chunk_id"]) == (
        "data-retention-policy", "2.0", "2.3", "data-retention-policy:2.0:2.3:1")
    assert "six years" in c["quote"] and len(res["retrieval"]) == 5
    assert all(s["supported"] and s["kept"] for s in res["sentences"])


def test_as_of_answers_from_the_superseded_version(assistant):
    now = assistant.ask("How long were customer due diligence records kept?")
    then = assistant.ask("How long were customer due diligence records kept?", as_of="2024-06-01")
    assert now["citations"][0]["version"] == "2.0" and "seven years" in now["answer"]
    assert then["citations"][0]["version"] == "1.0" and "five years" in then["answer"]


@pytest.mark.parametrize("question, reason", [
    ("My card 4111 1111 1111 1111 was charged twice, how long until the refund?", "PII_DETECTED"),
    ("Should we refund this customer's disputed payment?", "REQUIRES_PROFESSIONAL_ADVICE"),
    ("What is a good recipe for banana bread?", "OUT_OF_SCOPE"),
    ("What interest rate does Northwind Payments pay on savings accounts?", "NO_EVIDENCE"),
])
def test_refusal_reasons(fresh_assistant, question, reason):
    res = fresh_assistant.ask(question)
    assert res["refused"] and res["refusal_reason"] == reason
    assert res["answer"] == REFUSAL_TEXT[reason] and res["citations"] == []
    audit = fresh_assistant.audit(res["request_id"])
    assert audit["refusal_reason"] == reason
    if reason == "PII_DETECTED":
        assert "4111" not in res["answer"] and "4111" not in audit["question"]
        assert "[REDACTED:CARD_NUMBER]" in audit["question"] and res["retrieval"] == []


class OneBadSentence:
    """A generator whose second sentence cites the right chunk but says something else."""

    name = "test-generator"

    def generate(self, question, hits, idf):
        top = hits[0].chunk
        return Generated(sentences=[
            AnswerSentence(top.text.split(". ")[0].rstrip(".") + ".", [(top.doc_id, top.section)]),
            AnswerSentence("Refunds are paid in gold coins on the moon.", [(top.doc_id, top.section)]),
        ])


class OnlyBadSentences(OneBadSentence):
    def generate(self, question, hits, idf):
        g = super().generate(question, hits, idf)
        return Generated(sentences=g.sentences[1:])


def test_checker_removes_unsupported_sentences():
    a = Assistant(offline_settings(), store=MemoryStore(), generator=OneBadSentence())
    a.ingest_folder()
    res = a.ask("How long are complaint files kept after the complaint is closed?")
    assert not res["refused"] and "gold coins" not in res["answer"]
    assert [s["kept"] for s in res["sentences"]] == [True, False]
    assert res["sentences"][1]["issue"] == "not_supported"


def test_unsupported_answer_when_nothing_survives():
    a = Assistant(offline_settings(), store=MemoryStore(), generator=OnlyBadSentences())
    a.ingest_folder()
    res = a.ask("How long are complaint files kept after the complaint is closed?")
    assert res["refused"] and res["refusal_reason"] == "UNSUPPORTED_ANSWER"
    assert res["sentences"][0]["kept"] is False


def test_check_off_keeps_unsupported_sentences():
    a = Assistant(offline_settings(citation_check=False), store=MemoryStore(), generator=OneBadSentence())
    a.ingest_folder()
    res = a.ask("How long are complaint files kept after the complaint is closed?")
    assert "gold coins" in res["answer"]


def test_bad_inputs(assistant):
    with pytest.raises(AssistantError):
        assistant.ask("x", mode="fuzzy")
    with pytest.raises(AssistantError):
        assistant.ask("How long are complaint files kept?", as_of="31/12/2024")
    with pytest.raises(AssistantError):
        assistant.search("card 4111 1111 1111 1111", 5, "hybrid")


def test_documents_and_section_text(assistant):
    docs = assistant.documents()
    retention = [d for d in docs if d["doc_id"] == "data-retention-policy"]
    assert [(d["version"], d["in_force"]) for d in retention] == [("1.0", False), ("2.0", True)]
    sec = assistant.section_text("kyc-cdd-policy", "3.1", "3.2")
    assert sec["heading"] == "Periodic review" and "12 months" in sec["text"]
    assert assistant.section_text("kyc-cdd-policy", "3.1", "99") is None


def test_upload_replaces_and_dedupes(fresh_assistant):
    text = """---
doc_id: travel-rule-note
title: Travel Rule Note
version: 1.0
effective_date: 2025-02-01
owner: Compliance
supersedes:
---

## 1 Scope

Crypto asset transfers are not offered by Northwind Payments Ltd, so the travel rule
for crypto asset transfers does not apply.
"""
    first = fresh_assistant.ingest_text(text, "travel.md")
    again = fresh_assistant.ingest_text(text, "travel.md")
    assert first["created"] and not again["created"] and first["chunks"] == 1
    res = fresh_assistant.ask("Does the travel rule for crypto asset transfers apply?")
    assert not res["refused"] and res["citations"][0]["doc_id"] == "travel-rule-note"
    with pytest.raises(AssistantError):
        fresh_assistant.ingest_text("no front matter", "bad.md")


NOTE_DOC = """---
doc_id: sanctions-note
title: Sanctions Screening Note
version: 1.0
effective_date: 2025-03-01
owner: MLRO
supersedes:
---

## 1 Scope

Sanctions screening lists are refreshed every night at 02:00.
"""


def test_replicas_sharing_a_store_pick_up_each_others_uploads():
    store = MemoryStore()
    a = Assistant(offline_settings(), store=store)
    a.bootstrap()
    b = Assistant(offline_settings(), store=store)
    b.bootstrap()
    assert not b.sync(force=True)  # nothing changed yet
    a.ingest_text(NOTE_DOC, "sanctions-note.md")
    b.sync_interval_s = 3600
    assert not b.sync()  # inside the check interval: no store read
    assert b.sync(force=True)
    assert b.corpus_version == a.corpus_version
    assert any(d["doc_id"] == "sanctions-note" for d in b.documents())


def test_sync_keeps_serving_when_the_store_fails(fresh_assistant):
    def boom():
        raise RuntimeError("database down")

    fresh_assistant.store.corpus_revision = boom
    before = fresh_assistant.corpus_version
    assert not fresh_assistant.sync(force=True)
    assert fresh_assistant.corpus_version == before


def test_in_process_stats_and_metrics(fresh_assistant):
    fresh_assistant.ask("How long are complaint files kept after the complaint is closed?")
    fresh_assistant.ask("What is a good recipe for banana bread?")
    stats = {d["doc_id"]: d for d in fresh_assistant.store.doc_stats()}
    assert stats["data-retention-policy"]["answers_citing"] == 1
    assert fresh_assistant.store.refusal_stats() == {"OUT_OF_SCOPE": 1}
    assert fresh_assistant.metrics.value("regrag_ask_total", outcome="refused", reason="OUT_OF_SCOPE",
                                         mode="hybrid") == 1


def test_answer_cache_hit_returns_the_same_answer():
    fake = FakeRedis()
    from regrag.cache import Cache

    a = Assistant(offline_settings(), store=MemoryStore(), cache=Cache(fake))
    a.ingest_folder()
    q = "How long are complaint files kept after the complaint is closed?"
    first, second = a.ask(q), a.ask("  how long are complaint files kept after the complaint is CLOSED? ")
    assert first["cache"] == "miss" and second["cache"] == "hit"
    assert first["answer"] == second["answer"] and first["request_id"] != second["request_id"]
    assert a.audit(second["request_id"])["cache"] == "hit"
    # personal data never reaches the cache
    # the address is built at runtime so no literal address sits in the repository
    a.ask("email me at " + "@".join(["someone", "example.org"]) + " about complaint files")
    assert all("example.org" not in str(v) for v in fake.data.values())


def test_health_and_ready(assistant):
    h = assistant.health()
    assert h["documents"] == 9 and h["chunks"] == 71 and h["store"] == "memory"
    assert assistant.ready() == (True, {"index": True, "store": True})
