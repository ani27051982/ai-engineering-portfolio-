# Author: Animesh Kumar Dubey

"""Parsing, chunking, offsets and idempotent storage."""

import pytest

from docqa.ingest import IngestError, chunk_page, parse_document
from docqa.store import Store
from docqa.text import sentences
from scripts.pdfwriter import parse_source, render_pdf
from tests.conftest import SAMPLE_DIR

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
    from docqa.service import DocQA
    from tests.conftest import make_settings

    settings = make_settings(tmp_path)
    DocQA(settings).ingest_bytes((SAMPLE_DIR / "office-guide.md").read_bytes(), "office-guide.md")
    reopened = Store(settings.db_path)
    chunks, matrix = reopened.load_chunks()
    assert len(chunks) == matrix.shape[0] > 0
    assert reopened.page_text(chunks[0].doc_id, 1).startswith("Alder Falls Office Guide")
