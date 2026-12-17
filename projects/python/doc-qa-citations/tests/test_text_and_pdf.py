# Author: Animesh Kumar Dubey

"""Text normalisation, sentence splitting, tokenising and the sample PDF writer."""

import io

from pypdf import PdfReader

from docqa.text import (
    normalize_page,
    sentences,
    split_sentences,
    stem,
    strip_repeated_lines,
    tokenize,
)
from scripts.build_sample_pdfs import main as build_main
from scripts.pdfwriter import parse_source, render_pdf
from tests.conftest import SAMPLE_DIR


def test_tokenize_drops_stopwords_and_stems():
    tokens = tokenize("How many vacation days do the employees get?")
    assert tokens == ["vacation", "day", "employe"]
    assert stem("employees") == stem("employee")
    assert stem("policies") == "policy"
    assert stem("approved") == stem("approve")


def test_normalize_joins_wrapped_lines_repairs_hyphens_and_keeps_headings():
    raw = (
        "Working hours\nThe standard week is 38 hours and every-\nbody uses flex\ntime.\n"
        "- First item."
    )
    text = normalize_page(raw)
    assert text.split("\n\n") == [
        "Working hours",
        "The standard week is 38 hours and everybody uses flex time.",
        "- First item.",
    ]


def test_sentence_spans_are_exact_and_respect_abbreviations():
    text = "Bring a laptop, e.g. the company one. Then report it! Done?\n\nNew paragraph"
    spans = split_sentences(text)
    assert [text[s:e] for s, e in spans] == [
        "Bring a laptop, e.g. the company one.",
        "Then report it!",
        "Done?",
        "New paragraph",
    ]


def test_running_footers_are_removed():
    bodies = ["Leave rules.", "Travel rules.", "Device rules.", "Exit rules."]
    pages = [f"{body}\nLarkspur | Guide | Page {i} of 4" for i, body in enumerate(bodies, start=1)]
    assert strip_repeated_lines(pages) == bodies
    assert strip_repeated_lines(pages[:2]) == pages[:2]  # too few pages to tell


def test_pdf_writer_output_is_readable_by_pypdf():
    source = (
        "Title: Test Guide\nFooter: Page {page} of {pages}\n\n# Section (one)\n"
        "A sentence with a backslash \\ and parentheses (like these).\n\n=== PAGE ===\n"
        "Second page text."
    )
    data = render_pdf(parse_source(source), author="Tests")
    reader = PdfReader(io.BytesIO(data))
    assert data.startswith(b"%PDF-1.4")
    assert reader.metadata.title == "Test Guide"
    assert len(reader.pages) == 2
    first = reader.pages[0].extract_text()
    assert "Section (one)" in first
    assert "backslash \\ and parentheses (like these)." in first
    assert "Page 2 of 2" in reader.pages[1].extract_text()


def test_committed_sample_pdfs_match_their_source(capsys):
    assert build_main(["--check"]) == 0
    assert len(list(SAMPLE_DIR.glob("*.pdf"))) == 4


def test_sentences_helper():
    assert sentences("One two. Three four.") == ["One two.", "Three four."]
