# Author: Animesh Kumar Dubey

"""Text normalisation, sentence splitting, tokenising and the sample PDF writer."""

import io

import pytest
from pypdf import PdfReader

from docqa.text import (
    normalize_page,
    sentences,
    split_sentences,
    stem,
    storable,
    strip_repeated_lines,
    tokenize,
    words,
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


@pytest.mark.parametrize("word", ["terms", "items", "forms", "systems", "casino", "yes"])
def test_a_word_that_ends_like_an_abbreviation_ends_its_sentence(word):
    assert sentences(f"Read the {word}. The fee is 5 EUR.") == [
        f"Read the {word}.", "The fee is 5 EUR."]


def test_abbreviations_are_whole_words():
    assert len(sentences("Ask Dr. Weber (approx. 5 minutes). See No. 7, e.g. on Monday.")) == 2
    assert sentences("Is it covered? No. Ask the shop.") == [
        "Is it covered?", "No.", "Ask the shop."]


def test_values_in_a_repeated_layout_are_kept():
    pages = [f"Larkspur price list\nProduct {name}\nPrice\n{price} EUR\nPage {n} of 3"
             for n, (name, price) in enumerate([("alpha", 10), ("beta", 20), ("gamma", 30)], 1)]
    text = "\n".join(strip_repeated_lines(pages))
    assert [f"{p} EUR" in text for p in (10, 20, 30)] == [True] * 3
    assert "Page" not in text and "Larkspur" not in text  # the running header and footer


def test_bare_page_numbers_go_and_bare_values_stay():
    bodies = ["Leave rules.", "Travel rules.", "Device rules."]
    assert strip_repeated_lines([f"{b}\n- {n} -" for n, b in enumerate(bodies, 7)]) == bodies
    counts = [f"{b}\n{v}" for b, v in zip(bodies, (5, 5, 5))]
    assert strip_repeated_lines(counts) == counts


def test_superscripts_and_fractions_are_not_turned_into_other_numbers():
    text = normalize_page("The load is 10\u2075 N on 20 m\u00b2, 1\u00bd cups. The \ufb01le.")
    assert text == "The load is 10\u2075 N on 20 m\u00b2, 1\u00bd cups. The file."
    assert words("10\u2075 N on 20 m\u00b2") == ["10", "5", "n", "on", "20", "m2"]
    assert normalize_page("Leave: 27\u2460 days.") == "Leave: 27\u2460 days."  # a footnote mark
    assert words("27\u2460 days") == ["27", "1", "days"]


def test_words_of_other_scripts_are_whole_tokens():
    assert tokenize("Die Größe des Cafés") == ["die", "größ", "des", "café"]
    assert tokenize("कितने दिन") == ["कितने", "दिन"]
    assert sentences("छुट्टी 27 दिन है। होटल 160 यूरो है।") == ["छुट्टी 27 दिन है।", "होटल 160 यूरो है।"]


def test_storable_replaces_what_a_database_refuses_and_keeps_the_length():
    raw = "a\x00b\ud800c"
    assert storable(raw) == "a b\ufffdc" and len(storable(raw)) == len(raw)
