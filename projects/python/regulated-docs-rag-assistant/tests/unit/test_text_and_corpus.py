# Unit tests for the tokenizer, sentence splitter, front matter parsing, section-aware chunking
# and the choice of document versions in force on a date.
#
# Author: Animesh Kumar Dubey

from datetime import date

import pytest

from regrag.corpus import CorpusError, Section, chunk_section, corpus_version, in_force, load_corpus, parse_document
from regrag.text import normalise_question, split_sentences, stem, tokenize

from ..conftest import CORPUS

DOC = """---
doc_id: test-policy
title: Test Policy
version: 1.2
effective_date: 2024-03-01
owner: Compliance
supersedes:
---

# Test Policy

Preamble text is not indexed.

## 1 Purpose

This policy exists for tests. It has two sentences.

## 2 Rules

### 2.1 First rule

- Items are sentences.
- Each item counts once.
"""


def test_tokenize_drops_stopwords_and_strips_plurals():
    assert tokenize("The policies of the Firm's customers, and analysis!") == ["policy", "firm", "s", "customer",
                                                                              "analysis"]
    assert stem("business") == "business" and stem("status") == "status" and stem("days") == "day"


def test_split_sentences_handles_list_items_and_full_stops():
    text = "First sentence. Second one 12 months later.\n\n- item one\n- item two"
    assert split_sentences(text) == ["First sentence.", "Second one 12 months later.", "item one", "item two"]


def test_normalise_question():
    assert normalise_question("  How   LONG?\n") == "how long?"


def test_parse_document_sections_and_chunk_ids():
    doc = parse_document(DOC, "test.md")
    assert doc.key == "test-policy:1.2" and doc.effective_date == date(2024, 3, 1) and doc.supersedes is None
    assert [s.number for s in doc.sections] == ["1", "2.1"]  # "2 Rules" has no body text
    assert [c.chunk_id for c in doc.chunks] == ["test-policy:1.2:1:1", "test-policy:1.2:2.1:1"]
    assert "Preamble" not in " ".join(c.text for c in doc.chunks)
    assert doc.chunks[1].marker == "[test-policy \u00a72.1]"
    assert doc.chunks[1].text == "Items are sentences. Each item counts once."


@pytest.mark.parametrize("bad, message", [
    ("no front matter", "front matter"),
    (DOC.replace("doc_id: test-policy", "doc_id: Bad Id"), "doc_id"),
    (DOC.replace("version: 1.2", "version: v1"), "version"),
    (DOC.replace("effective_date: 2024-03-01", "effective_date: 01/03/2024"), "effective_date"),
    (DOC.replace("owner: Compliance\n", ""), "owner"),
])
def test_parse_document_rejects_bad_input(bad, message):
    with pytest.raises(CorpusError, match=message):
        parse_document(bad)


def test_long_section_is_split_with_one_sentence_overlap():
    body = " ".join(f"Sentence number {i} has exactly seven words." for i in range(30))
    chunks = chunk_section(Section("3", "Long", body), max_words=40, overlap_sentences=1)
    assert len(chunks) > 1
    assert all(len(c.split()) <= 40 for c in chunks)
    for prev, nxt in zip(chunks, chunks[1:], strict=False):
        assert nxt.startswith(split_sentences(prev)[-1])


def test_committed_corpus_shape():
    docs = load_corpus(CORPUS)
    assert len(docs) == 9 and len({d.doc_id for d in docs}) == 8
    assert sum(len(d.chunks) for d in docs) == 71
    assert all(c.words <= 160 for d in docs for c in d.chunks)
    ids = [c.chunk_id for d in docs for c in d.chunks]
    assert len(ids) == len(set(ids))


def test_in_force_picks_the_current_version():
    docs = load_corpus(CORPUS)
    assert "data-retention-policy:2.0" in in_force(docs, date(2026, 1, 1))
    assert "data-retention-policy:1.0" in in_force(docs, date(2024, 6, 1))
    assert not any(k.startswith("data-retention-policy") for k in in_force(docs, date(2020, 1, 1)))


def test_corpus_version_changes_with_content():
    docs = load_corpus(CORPUS)
    v1 = corpus_version(docs)
    other = parse_document(DOC, "t.md")
    assert corpus_version(docs + [other]) != v1 and corpus_version(list(reversed(docs))) == v1
