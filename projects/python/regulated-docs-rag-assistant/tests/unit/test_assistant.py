# Unit tests for the ask pipeline: every refusal reason, the citation check removing an
# unsupported sentence, as-of answers from a superseded version, audit records without
# personal data, uploads, the in-process statistics and the answer cache.
#
# Author: Animesh Kumar Dubey

import hashlib
import json
import threading
from datetime import UTC, date, datetime

import pytest

from regrag import assistant as assistant_module
from regrag.assistant import MODEL_FAILURE_TEXT, REFUSAL_TEXT, Assistant, AssistantError, UnavailableError
from regrag.cache import Cache
from regrag.citations import AnswerSentence
from regrag.embeddings import EmbeddingError, HashingEmbedder
from regrag.generate import ExtractiveGenerator, Generated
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
    # the removed sentence is counted; its text is in no part of the response or the audit record
    assert [s["kept"] for s in res["sentences"]] == [True] and res["removed_sentences"] == 1
    assert "gold coins" not in json.dumps(res) and "gold coins" not in json.dumps(a.audit(res["request_id"]))
    assert res["citation_check"] is True


def test_unsupported_answer_when_nothing_survives():
    a = Assistant(offline_settings(), store=MemoryStore(), generator=OnlyBadSentences())
    a.ingest_folder()
    res = a.ask("How long are complaint files kept after the complaint is closed?")
    assert res["refused"] and res["refusal_reason"] == "UNSUPPORTED_ANSWER"
    assert res["sentences"] == [] and res["removed_sentences"] == 1 and "gold coins" not in json.dumps(res)
    assert res["refusal_detail"] == "the citation check removed every sentence (not_supported)"


def test_check_off_keeps_unsupported_sentences():
    a = Assistant(offline_settings(citation_check=False), store=MemoryStore(), generator=OneBadSentence())
    a.ingest_folder()
    res = a.ask("How long are complaint files kept after the complaint is closed?")
    assert "gold coins" in res["answer"] and res["removed_sentences"] == 0
    assert res["citation_check"] is False  # the response says that nothing was checked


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


COMPLAINTS = "How long are complaint files kept after the complaint is closed?"


def _retention(version, effective, years):
    return (f"---\ndoc_id: data-retention-policy\ntitle: Data Retention and Deletion Policy\nversion: {version}\n"
            f"effective_date: {effective}\nowner: Data Protection Officer\nsupersedes: data-retention-policy:2.0\n---\n"
            "\n## 2 Retention periods\n\n### 2.3 Complaint records\n\nComplaint files, including the final response "
            f"letter, are kept for {years} years after the complaint is closed.\n")


# ---- ingestion -----------------------------------------------------------------------------


def test_a_folder_reindex_keeps_uploaded_versions(fresh_assistant):
    fresh_assistant.ingest_text(_retention("3.0", "2025-06-01", "nine"), "v3.md")
    out = fresh_assistant.ingest_folder()
    assert out["documents"] == 9 and out["changed"] == 0
    in_force = {f"{d['doc_id']}:{d['version']}" for d in fresh_assistant.documents() if d["in_force"]}
    assert "data-retention-policy:3.0" in in_force and len(fresh_assistant.docs) == 10
    assert "nine years" in fresh_assistant.ask(COMPLAINTS)["answer"]


def test_a_reindex_replaces_a_changed_file(fresh_assistant, tmp_path):
    (tmp_path / "v2.md").write_text(_retention("2.0", "2025-01-15", "eight"), encoding="utf-8")
    out = fresh_assistant.ingest_folder(tmp_path)
    assert (out["documents"], out["changed"], len(fresh_assistant.docs)) == (1, 1, 9)
    assert "eight years" in fresh_assistant.ask(COMPLAINTS)["answer"]


def test_a_renamed_policy_leaves_force_and_is_not_cited(fresh_assistant):
    text = _retention("1.0", "2025-06-01", "ten").replace("doc_id: data-retention-policy",
                                                          "doc_id: records-retention-standard")
    fresh_assistant.ingest_text(text, "standard.md")
    flags = {f"{d['doc_id']}:{d['version']}": d["in_force"] for d in fresh_assistant.documents()}
    assert flags["records-retention-standard:1.0"]
    assert not flags["data-retention-policy:2.0"] and not flags["data-retention-policy:1.0"]
    res = fresh_assistant.ask(COMPLAINTS)
    assert "ten years" in res["answer"]
    assert not any(r["doc_id"] == "data-retention-policy" for r in res["retrieval"])


class SlowFirstIndex:
    """Holds the first rebuild until the second upload had its chance to finish."""

    def __init__(self, assistant):
        self.real, self.first = assistant._rebuild, threading.Event()
        self.go_on, self.calls = threading.Event(), 0

    def __call__(self, *args):
        self.calls += 1
        if self.calls == 1:
            self.first.set()
            self.go_on.wait(1.0)
        self.real(*args)


def test_two_uploads_at_once_end_with_the_newest_index(fresh_assistant):
    a = fresh_assistant
    slow = SlowFirstIndex(a)
    a._rebuild = slow
    one = threading.Thread(target=a.ingest_text, args=(_retention("3.0", "2025-06-01", "nine"), "v3.md"))
    one.start()
    assert slow.first.wait(5)
    two = threading.Thread(target=a.ingest_text, args=(_retention("4.0", "2025-07-01", "ten"), "v4.md"))
    two.start()
    two.join(0.3)
    slow.go_on.set()
    one.join(5)
    two.join(5)
    assert "ten years" in a.ask(COMPLAINTS)["answer"] and len(a.docs) == 11


def test_a_request_does_not_wait_for_a_reload_in_another_thread(fresh_assistant):
    a = fresh_assistant
    held, release = threading.Event(), threading.Event()

    def hold():
        with a._corpus_lock:
            held.set()
            release.wait(5)

    t = threading.Thread(target=hold)
    t.start()
    held.wait(5)
    a.sync_interval_s = 0
    try:
        assert a.sync() is False and "six years" in a.ask(COMPLAINTS)["answer"]
    finally:
        release.set()
        t.join()


def test_reembedding_keeps_an_upload_that_arrives_meanwhile():
    store = MemoryStore()
    Assistant(offline_settings(), store=store).ingest_folder()
    b = Assistant(offline_settings(embedding_dim=64), store=store)
    real, calls = b._embed_docs, []

    def embed_then_upload(docs):
        calls.append(len(docs))
        if len(calls) == 1:
            Assistant(offline_settings(), store=store).ingest_text(NOTE_DOC, "sanctions-note.md")
        return real(docs)

    b._embed_docs = embed_then_upload
    b.bootstrap()
    assert calls == [9, 10] and any(d.doc_id == "sanctions-note" for d in b.docs)


def test_an_upload_never_mixes_vectors_of_two_embedders(fresh_assistant):
    other = Assistant(offline_settings(embedding_dim=64), store=fresh_assistant.store)
    with pytest.raises(AssistantError, match="stored vectors were made by hashing-stand-in-384"):
        other.ingest_text(NOTE_DOC, "sanctions-note.md")
    assert len(fresh_assistant.store.load_documents()[0]) == 9


def test_uploads_are_checked_before_they_are_stored(fresh_assistant):
    a = fresh_assistant
    for text, message in [(NOTE_DOC.replace("Sanctions screening", "Sanctions\x00screening"), "NUL"),
                          (NOTE_DOC.replace("Sanctions screening", "Sanctions\ud83d screening"), "surrogate"),
                          (NOTE_DOC.replace("2025-03-01", "0025-03-01"), "years 1900"),
                          (NOTE_DOC.replace("version: 1.0", "version: " + "9" * 5000), "more than 40"),
                          (NOTE_DOC.replace("## 1 Scope", f"## 1.{'1' * 60} Scope"), "more than 40")]:
        with pytest.raises(AssistantError, match=message):
            a.ingest_text(text, "x.md")
    assert len(a.docs) == 9


# ---- dates ------------------------------------------------------------------------------------


def test_today_is_the_utc_date(fresh_assistant, monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            # 01:30 on the 15th in Kolkata or Berlin, still the 14th in UTC
            moment = datetime(2025, 1, 14, 22, 30, tzinfo=UTC)
            return moment.astimezone(tz) if tz else datetime(2025, 1, 15, 1, 30)

    monkeypatch.setattr(assistant_module, "datetime", Clock)
    res = fresh_assistant.ask("How long were customer due diligence records kept?")
    assert res["as_of"] == "2025-01-14" and res["citations"][0]["version"] == "1.0"


def test_dates_before_1900_are_a_client_error(assistant):
    for value in ("0001-01-01", date(1899, 12, 31)):
        with pytest.raises(AssistantError, match="1900"):
            assistant.ask("How long are complaint files kept?", as_of=value)


# ---- citations and personal data --------------------------------------------------------------


def test_only_markers_that_support_the_sentence_reach_the_reader():
    class InventsMarkers(OneBadSentence):
        def generate(self, question, hits, idf):
            top, other = hits[0].chunk, hits[1].chunk
            return Generated(sentences=[AnswerSentence(top.text.split(". ")[0].rstrip(".") + ".", [
                ("gdpr-article", "99.9"), (other.doc_id, other.section), (top.doc_id, top.section)])])

    a = Assistant(offline_settings(), store=MemoryStore(), generator=InventsMarkers())
    a.ingest_folder()
    res = a.ask(COMPLAINTS)
    assert res["answer"].endswith(". [data-retention-policy \u00a72.3]") and res["answer"].count("[") == 1
    assert [c["chunk_id"] for c in res["citations"]] == ["data-retention-policy:2.0:2.3:1"]
    assert res["sentences"][0]["markers"] == ["[data-retention-policy \u00a72.3]"]


def test_a_card_number_with_its_expiry_date_is_never_stored(fresh_assistant):
    question = "Why was the refund to card 4111 1111 1111 1111 12/27 declined?"
    res = fresh_assistant.ask(question)
    record = fresh_assistant.audit(res["request_id"])
    assert res["refusal_reason"] == "PII_DETECTED" and "4111" not in json.dumps(record)
    # the hash is over the redacted text: over the original it would let anyone try all numbers
    assert record["question_sha256"] == hashlib.sha256(record["question"].encode()).hexdigest()
    assert record["question_sha256"] != hashlib.sha256(question.encode()).hexdigest()


def test_text_that_cannot_be_stored_is_a_client_error(assistant):
    for bad in ("complaint\x00files", "complaint \ud83d files"):
        with pytest.raises(AssistantError):
            assistant.ask(bad)
        with pytest.raises(AssistantError):
            assistant.search(bad)


# ---- failures of the model and the embedding service ------------------------------------------


class FailsOnce(ExtractiveGenerator):
    def __init__(self):
        super().__init__()
        self.calls = 0

    def generate(self, question, hits, idf):
        self.calls += 1
        if self.calls == 1:
            return Generated(refusal="UNSUPPORTED_ANSWER", detail="model call failed", failed=True)
        return super().generate(question, hits, idf)


def test_a_model_failure_is_named_and_not_cached():
    a = Assistant(offline_settings(), store=MemoryStore(), generator=FailsOnce(), cache=Cache(FakeRedis()))
    a.ingest_folder()
    first, second = a.ask(COMPLAINTS), a.ask(COMPLAINTS)
    assert first["refusal_reason"] == "UNSUPPORTED_ANSWER" and first["answer"] == MODEL_FAILURE_TEXT
    assert a.audit(first["request_id"])["refusal_detail"] == "model call failed"
    assert not second["refused"] and second["cache"] == "miss"
    assert a.ask(COMPLAINTS)["cache"] == "hit"


class BrokenQueries(HashingEmbedder):
    down = True

    def embed_query(self, text):
        if self.down:
            raise EmbeddingError("embeddings request failed: ConnectError")
        return self.embed([text])[0]


def test_an_embedding_outage_falls_back_to_keywords_and_says_so():
    a = Assistant(offline_settings(), store=MemoryStore(), embedder=BrokenQueries(), cache=Cache(FakeRedis()))
    a.ingest_folder()
    res = a.ask(COMPLAINTS)
    assert "six years" in res["answer"] and "keywords only" in res["ranking_note"]
    assert "keywords only" in a.audit(res["request_id"])["ranking_note"]
    found = a.search("chargeback time limit", 3)
    assert len(found["results"]) == 3 and "keywords only" in found["ranking_note"]
    # dense mode has nothing to rank with: an error, and still an audit record
    with pytest.raises(UnavailableError):
        a.ask(COMPLAINTS, mode="dense")
    record = a.store.recent_audit(1)[0]
    assert record["mode"] == "dense" and record["refused"] and "embedding service" in record["refusal_detail"]
    with pytest.raises(UnavailableError):
        a.search("chargeback time limit", 3, "dense")
    a.embedder.down = False
    again = a.ask(COMPLAINTS)
    assert again["cache"] == "miss" and again["ranking_note"] is None  # the fallback was not cached


def test_an_upload_during_an_embedding_outage_stores_nothing(fresh_assistant):
    def down(texts):
        raise EmbeddingError("embeddings request failed: ConnectError")

    fresh_assistant.embedder.embed = down
    with pytest.raises(UnavailableError, match="nothing was stored"):
        fresh_assistant.ingest_text(NOTE_DOC, "note.md")
    assert len(fresh_assistant.docs) == 9


def test_an_unexpected_error_leaves_an_audit_record():
    class Breaks(ExtractiveGenerator):
        def generate(self, question, hits, idf):
            raise ZeroDivisionError

    a = Assistant(offline_settings(), store=MemoryStore(), generator=Breaks())
    a.ingest_folder()
    with pytest.raises(ZeroDivisionError):
        a.ask(COMPLAINTS)
    assert a.store.recent_audit(1)[0]["refusal_detail"] == "internal error: ZeroDivisionError"


def test_changed_settings_never_reuse_an_answer():
    redis = FakeRedis()
    unchecked = Assistant(offline_settings(citation_check=False), store=MemoryStore(), generator=OneBadSentence(),
                          cache=Cache(redis))
    checked = Assistant(offline_settings(), store=MemoryStore(), generator=OneBadSentence(), cache=Cache(redis))
    unchecked.ingest_folder()
    checked.ingest_folder()
    assert "gold coins" in unchecked.ask(COMPLAINTS)["answer"]
    res = checked.ask(COMPLAINTS)
    assert res["cache"] == "miss" and "gold coins" not in res["answer"]


def test_large_corpora_are_embedded_in_batches(fresh_assistant, monkeypatch):
    sizes = []
    real = fresh_assistant.embedder.embed
    monkeypatch.setattr(fresh_assistant.embedder, "embed", lambda texts: sizes.append(len(texts)) or real(texts))
    monkeypatch.setattr(assistant_module, "EMBED_BATCH", 30)
    vectors = fresh_assistant._embed_docs(fresh_assistant.docs)
    assert sizes == [30, 30, 11] and (vectors["kyc-cdd-policy:3.1:3.2:1"]
                                      == fresh_assistant.index.vectors["kyc-cdd-policy:3.1:3.2:1"]).all()
