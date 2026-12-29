# Author: Animesh Kumar Dubey

"""Parsing, chunking, offsets and idempotent storage."""

from pathlib import Path

import pytest
from pypdf.errors import LimitReachedError

from docqa.ingest import IngestError, ParseLimits, chunk_page, parse_document
from docqa.service import DocQA
from docqa.store import EmbedderMismatch, Store
from docqa.text import TEXT_VERSION, sentences
from scripts.pdfwriter import parse_source, render_pdf
from tests.conftest import SAMPLE_DIR, OtherEmbedder, make_settings

DATA = Path(__file__).parent / "data"
PAGE = (
    "Leave rules\n\n"
    "Full-time employees receive 27 days of leave. Part-time employees receive a share. "
    "Requests go through the HR system. Up to five days can be carried over. "
    "Carried over days expire on 31 March."
)


def test_chunks_have_exact_offsets_and_overlap():
    chunks = chunk_page(PAGE, page=3, max_words=12, overlap=1)
    assert len(chunks) > 2
    for c in chunks:
        assert PAGE[c.start:c.end] == c.text
        assert c.page == 3
    # the last sentence of one chunk opens the next
    last = sentences(chunks[0].text)[-1]
    assert chunks[1].text.startswith(last)
    assert [c.ord for c in chunks] == list(range(len(chunks)))


def test_without_overlap_chunks_do_not_share_text():
    chunks = chunk_page(PAGE, page=1, max_words=12, overlap=0)
    assert all(a.end <= b.start for a, b in zip(chunks, chunks[1:]))


def test_overlong_sentence_is_split_into_word_windows():
    text = " ".join(f"word{i}" for i in range(50)) + "."
    chunks = chunk_page(text, page=1, max_words=20, overlap=0)
    assert [len(c.text.split()) for c in chunks] == [20, 20, 10]


def test_pdf_pages_and_title_are_kept():
    data = (SAMPLE_DIR / "it-security-policy.pdf").read_bytes()
    doc = parse_document(data, "it-security-policy.pdf")
    assert doc.title == "IT Security Policy"
    assert doc.slug == "it-security-policy"
    assert len(doc.pages) == 4
    assert "at least 14 characters long" in doc.pages[1]
    assert not any("Page 2 of 4" in p for p in doc.pages)  # running footer removed


def test_markdown_title_and_text():
    raw = b"# Office Guide\n\nSee the [map](http://x).\n\n## Visitors\n\n**Register** early."
    doc = parse_document(raw, "guide.md")
    assert doc.title == "Office Guide"
    assert doc.pages == ["Office Guide\n\nSee the map.\n\nVisitors\n\nRegister early."]


def test_unsupported_and_empty_files_are_rejected():
    with pytest.raises(IngestError, match="unsupported file type"):
        parse_document(b"x", "sheet.xlsx")
    with pytest.raises(IngestError, match="no extractable text"):
        parse_document(b"   \n", "empty.txt")
    with pytest.raises(IngestError, match="cannot read PDF"):
        parse_document(b"not a pdf", "broken.pdf")


def test_reingesting_same_file_is_a_noop(qa):
    data = (SAMPLE_DIR / "office-guide.md").read_bytes()
    first = qa.ingest_bytes(data, "office-guide.md")
    revision = qa.store.revision()
    second = qa.ingest_bytes(data, "office-guide.md")
    assert first.created and not second.created
    assert second.document.id == first.document.id
    assert qa.store.counts() == {"documents": 1, "chunks": first.document.chunks}
    assert qa.store.revision() == revision


def test_changed_file_with_same_name_replaces_old_version(qa):
    def pdf(text: str) -> bytes:
        return render_pdf(parse_source(f"Title: Notes\n\n{text}"))

    old = qa.ingest_bytes(pdf("The limit is 100 EUR per night."), "notes.pdf")
    new = qa.ingest_bytes(pdf("The limit is 120 EUR per night."), "notes.pdf")
    assert new.created and new.replaced == old.document.id
    assert [d.id for d in qa.store.list_documents()] == [new.document.id]
    assert "120 EUR" in qa.search("limit per night", "bm25", 1)[0].chunk.text


def test_store_persists_across_connections(tmp_path):
    settings = make_settings(tmp_path)
    DocQA(settings).ingest_bytes((SAMPLE_DIR / "office-guide.md").read_bytes(), "office-guide.md")
    reopened = Store(settings.db_path)
    chunks, matrix = reopened.load_chunks()
    assert len(chunks) == matrix.shape[0] > 0
    assert reopened.page_text(chunks[0].doc_id, 1).startswith("Alder Falls Office Guide")


def test_pdf_page_text_and_time_limits():
    pages = "\n\n=== PAGE ===\n".join(f"This is page number {n}." for n in range(1, 6))
    data = render_pdf(parse_source(f"Title: Long\n\n{pages}"))
    assert len(parse_document(data, "long.pdf", ParseLimits(pdf_pages=5)).pages) == 5
    with pytest.raises(IngestError, match="more than 4 pages"):
        parse_document(data, "long.pdf", ParseLimits(pdf_pages=4))
    with pytest.raises(IngestError, match="MAX_DOCUMENT_CHARS"):
        parse_document(data, "long.pdf", ParseLimits(chars=50))
    with pytest.raises(IngestError, match="MAX_DOCUMENT_CHARS"):
        parse_document(b"More than ten characters.", "long.txt", ParseLimits(chars=10))
    with pytest.raises(IngestError, match="PARSE_TIMEOUT_S"):
        parse_document(data, "long.pdf", ParseLimits(seconds=-1))


def test_the_time_limit_also_ends_a_single_slow_page(monkeypatch):
    clock = iter(range(10**6))  # every look at the clock takes a second
    monkeypatch.setattr("docqa.ingest.time.monotonic", lambda: next(clock))
    data = render_pdf(parse_source("Title: Slow\n\n" + "\n\n".join(["Some text."] * 10)))
    assert len(parse_document(data, "slow.pdf", ParseLimits(seconds=1000)).pages) == 1
    with pytest.raises(IngestError, match="PARSE_TIMEOUT_S"):
        parse_document(data, "slow.pdf", ParseLimits(seconds=10))


def test_encrypted_and_damaged_pdfs_do_not_stop_a_folder(qa, tmp_path, monkeypatch):
    from docqa import ingest

    folder = tmp_path / "in"
    folder.mkdir()
    (folder / "a.txt").write_text("The first file is fine.")
    (folder / "b.pdf").write_bytes((DATA / "aes256.pdf").read_bytes())
    (folder / "c.txt").write_text("The last file is fine too.")
    first, encrypted, last = qa.ingest_paths([folder])
    assert first.result.created and last.result.created
    # read when the optional package "cryptography" happens to be installed
    assert encrypted.error is None or "encrypted with AES" in encrypted.error

    for error in (LimitReachedError("too deep"), AttributeError("x"), RecursionError("y")):
        def broken(*_args, _error=error):
            raise _error

        monkeypatch.setattr(ingest, "PdfReader", broken)
        with pytest.raises(IngestError, match="cannot read PDF"):
            parse_document(b"%PDF-1.4", "broken.pdf")


def test_a_correction_that_equals_another_file_retires_the_old_version(qa):
    qa.ingest_bytes(b"The limit is 100 EUR per night.", "a.txt")
    old = qa.ingest_bytes(b"The limit is 200 EUR per night.", "b.txt").document
    revision = qa.store.revision()
    result = qa.ingest_bytes(b"The limit is 100 EUR per night.", "b.txt")
    assert not result.created and result.replaced == old.id
    assert result.document.source == "a.txt" and qa.store.revision() == revision + 1
    assert [d.source for d in qa.store.list_documents()] == ["a.txt"]
    assert not any("200" in c.text for c in qa.store.load_chunks()[0])


def test_a_document_read_by_an_older_release_is_rebuilt_when_it_is_sent_again(qa):
    data = "Die Größe beträgt 12 Meter.".encode()
    first = qa.ingest_bytes(data, "masse.txt").document
    with qa.store._conn:  # as the previous release left it
        qa.store._conn.execute("DELETE FROM text_versions")
        qa.store._conn.execute("UPDATE chunks SET text = 'old rules'")
    assert qa.store.text_version(first.id) == 1
    again = qa.ingest_bytes(data, "copy.txt")
    assert again.created and again.document.source == "masse.txt"  # keeps its name
    assert again.replaced is None  # it is the same version, not an earlier one
    assert qa.store.text_version(first.id) == TEXT_VERSION
    assert [c.text for c in qa.store.load_chunks()[0]] == ["Die Größe beträgt 12 Meter."]
    assert not qa.ingest_bytes(data, "masse.txt").created


def test_a_process_with_another_embedder_cannot_mix_vectors(tmp_path):
    settings = make_settings(tmp_path)
    running = DocQA(settings)
    running.ingest_bytes(b"The office opens at seven.", "office.txt")
    DocQA(settings, embedder=OtherEmbedder()).close()  # re-embeds the corpus
    for call in (lambda: running.ingest_bytes(b"Parking is free.", "parking.txt"),
                 lambda: running.search("office", "vector", 1)):
        with pytest.raises(EmbedderMismatch, match="restarting every process"):
            call()
    assert running.search("office", "bm25", 1)  # needs no vectors
    assert running.store.counts()["documents"] == 1
    fresh = DocQA(settings)  # a restart re-embeds
    assert fresh.search("office", "vector", 1) and fresh.ingest_bytes(b"Parking.", "p.txt").created


def test_a_file_with_mixed_vectors_repairs_itself(tmp_path):
    settings = make_settings(tmp_path)
    qa = DocQA(settings)
    qa.ingest_bytes(b"The office opens at seven.", "office.txt")
    qa.ingest_bytes(b"Parking is free of charge.", "parking.txt")
    with qa.store._conn:  # an older release could leave this behind
        qa.store._conn.execute("UPDATE chunks SET embedding = zeroblob(256) WHERE id = 1")
    assert qa.store.mixed_vectors()
    qa.close()
    assert len(DocQA(settings).search("office parking", "vector", 5)) == 2


def test_chunks_added_during_a_re_embedding_are_not_left_behind(tmp_path):
    settings = make_settings(tmp_path)
    old = DocQA(settings)
    old.ingest_bytes(b"The office opens at seven.", "office.txt")

    class Interrupted(OtherEmbedder):
        def embed(self, texts):
            if old.store.counts()["documents"] == 1:  # another process stores a document now
                old.ingest_bytes(b"Parking is free of charge.", "parking.txt")
            return super().embed(texts)

    new = DocQA(settings, embedder=Interrupted())
    assert not new.store.mixed_vectors()
    assert len(new.search("office parking", "vector", 5)) == 2


def test_content_that_vanishes_during_a_duplicate_check_is_stored(qa, monkeypatch):
    shared = b"The limit is 100 EUR per night."
    qa.ingest_bytes(shared, "a.txt")
    qa.ingest_bytes(b"The limit is 200 EUR per night.", "b.txt")
    real = qa.store.drop_other_version

    def drop(source, sha256):
        monkeypatch.undo()  # once: another process replaces a.txt at this very moment
        qa.ingest_bytes(b"The limit is 300 EUR per night.", "a.txt")
        return real(source, sha256)

    monkeypatch.setattr(qa.store, "drop_other_version", drop)
    assert qa.ingest_bytes(shared, "b.txt").created
    texts = {c.slug: c.text for c in qa.store.load_chunks()[0]}
    assert "300" in texts["a"] and "100" in texts["b"]
