# Tests for tokenising, Markdown parsing, document chunking, the hashing
# embedder and versioned prompts.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from graphrag_kb.chunking import chunk_body, chunk_document, make_document, parse_markdown
from graphrag_kb.embeddings import HashingEmbedder, cosine
from graphrag_kb.prompts import load_prompt, parse_prompt
from graphrag_kb.text import contains_fact, content_terms, count_tokens, split_sentences, support, tokenize

DOC = """---
id: svc-demo
title: Demo: a service
type: service
entity: Demo Service
---

# Demo: a service

Intro sentence one. Intro sentence two.

## Operations

The p99 latency is 120 ms. It runs in two regions.
"""


def test_tokenize_keeps_ids_and_versions():
    assert tokenize("INC-2041 hit v1.2 of the Ledger API") == ["inc-2041", "hit", "v1.2", "ledger", "api"]


def test_content_terms_drop_stopwords_and_stem():
    terms = content_terms("Which teams own the services?")
    assert "the" not in terms and "which" not in terms
    assert any(t.startswith("team") for t in terms)


def test_split_sentences_and_count_tokens():
    assert split_sentences("One. Two! Three?") == ["One.", "Two!", "Three?"]
    assert count_tokens("a, b") == 3


def test_contains_fact_is_normalised():
    assert contains_fact("Owned by  the PAYMENTS team.", "payments team")
    assert not contains_fact("Owned by Payments.", "Search")


def test_support_weights_rare_terms():
    df = {"ledger": 1, "team": 40}
    assert support(["ledger", "team"], "the ledger", df, 50) > support(["ledger", "team"], "the team", df, 50)


def test_parse_markdown_front_matter_with_colons():
    parsed = parse_markdown(DOC)
    assert parsed.meta["title"] == "Demo: a service"
    assert [h for h, _ in parsed.sections] == ["", "Operations"]


def test_make_document_and_hash():
    doc = make_document(DOC)
    assert (doc.doc_id, doc.doc_type, doc.entity) == ("svc-demo", "service", "Demo Service")
    assert make_document(DOC + "x").content_hash != doc.content_hash


def test_make_document_rejects_bad_ids():
    with pytest.raises(ValueError):
        make_document("no front matter", source="")
    with pytest.raises(ValueError):
        make_document(DOC, doc_id="Bad Id")


def test_chunks_carry_title_and_section_and_respect_budget():
    doc = make_document(DOC)
    chunks = chunk_document(doc, max_tokens=160)
    assert [c.chunk_id for c in chunks] == ["svc-demo#0", "svc-demo#1"]
    assert chunks[1].text.startswith("Demo: a service / Operations\n")
    assert chunk_body(chunks[1]).startswith("The p99 latency")
    long_doc = make_document(DOC + "\n## Notes\n\n" + " ".join(f"Note number {i} is here." for i in range(40)))
    small = chunk_document(long_doc, max_tokens=40)
    notes = [c for c in small if c.section == "Notes"]
    assert len(notes) > 3 and all(c.tokens <= 40 for c in notes)


def test_hashing_embedder_is_deterministic_and_similar_texts_are_close():
    emb = HashingEmbedder(64)
    a, b, c = emb.embed(["ledger api posting delay", "ledger api posting delays", "vendor contract renewal"])
    assert a == emb.embed(["ledger api posting delay"])[0]
    assert len(a) == 64
    assert cosine(a, b) > cosine(a, c)


def test_prompts_are_versioned():
    prompt = load_prompt("extract_graph")
    assert prompt.version == "extract_graph.v1"
    assert len(prompt.sha256) == 64
    custom = parse_prompt("---\nname: t\nversion: t.v2\n---\nHello $who")
    assert custom.render(who="you").strip() == "Hello you"
