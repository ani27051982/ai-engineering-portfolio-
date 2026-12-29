# Tests for LLM and pattern entity extraction and for resolving aliases into
# stable entities.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from graphrag_kb.chunking import chunk_document, make_document
from graphrag_kb.embeddings import HashingEmbedder
from graphrag_kb.extraction import LLMExtractor, PatternExtractor, parse_json_model
from graphrag_kb.models import ExtractionOutput
from graphrag_kb.resolution import entity_id, normalise_name, resolve

from .conftest import CORPUS
from .helpers import ScriptedModel, extraction

VALID = {
    "entities": [
        {"name": "Ledger API", "type": "SERVICE", "description": "Posts payments."},
        {"name": "Payments", "type": "TEAM"},
    ],
    "relations": [{"source": "Payments", "target": "Ledger API", "type": "OWNS", "weight": 8}],
    "claims": [{"subject": "Ledger API", "type": "RISK", "description": "Single region."}],
}


def _doc_and_chunk(name: str = "svc-ledger-api.md"):
    doc = make_document((CORPUS / name).read_text(), source=name)
    return doc, chunk_document(doc)[0]


def test_parse_json_model_tolerates_fences_and_prose():
    out = parse_json_model("Here:\n```json\n" + json.dumps(VALID) + "\n```", ExtractionOutput)
    assert out.relations[0].type == "OWNS"


def test_schema_rejects_unknown_types_and_dangling_endpoints():
    bad_type = {**VALID, "relations": [{"source": "Payments", "target": "Ledger API", "type": "LIKES"}]}
    with pytest.raises(ValidationError):
        ExtractionOutput.model_validate(bad_type)
    dangling = {**VALID, "relations": [{"source": "Payments", "target": "Nowhere", "type": "OWNS"}]}
    with pytest.raises(ValidationError):
        ExtractionOutput.model_validate(dangling)
    with pytest.raises(ValidationError):
        ExtractionOutput.model_validate({**VALID, "extra": 1})


def test_llm_extractor_accepts_valid_json_and_counts_tokens():
    doc, chunk = _doc_and_chunk()
    model = ScriptedModel(json.dumps(VALID))
    ext = LLMExtractor(model).extract(chunk, doc)
    assert ext.status == "ok" and ext.prompt_version == "extract_graph.v2"
    assert (ext.prompt_tokens, ext.completion_tokens) == (100, 20)
    assert "Ledger" in model.prompts[0] and "OWNS" in model.prompts[0]


def test_llm_extractor_retries_once_then_succeeds():
    doc, chunk = _doc_and_chunk()
    model = ScriptedModel("not json", json.dumps(VALID))
    ext = LLMExtractor(model).extract(chunk, doc)
    assert ext.status == "ok" and len(model.prompts) == 2
    assert "previous reply was rejected" in model.prompts[1]
    assert ext.prompt_tokens == 200


def test_llm_extractor_skips_after_two_invalid_replies(caplog):
    doc, chunk = _doc_and_chunk()
    model = ScriptedModel('{"entities": [{"name": "X", "type": "PLANET"}]}')
    ext = LLMExtractor(model).extract(chunk, doc)
    assert ext.status == "skipped" and ext.error and len(model.prompts) == 2
    assert ext.output == ExtractionOutput()
    assert any("skipped" in r.message for r in caplog.records)


def test_pattern_extractor_finds_relations_aliases_and_claims():
    doc, _ = _doc_and_chunk("svc-ledger-api.md")
    out = [PatternExtractor().extract(c, doc) for c in chunk_document(doc)]
    relations = {(r.source, r.type, r.target) for e in out for r in e.output.relations}
    assert ("Payments", "OWNS", "Ledger API") in relations
    assert all(e.prompt_tokens == 0 and e.extractor == "pattern-stand-in" for e in out)
    inc_doc = make_document((CORPUS / "inc-2041.md").read_text())
    claims = [c for ch in chunk_document(inc_doc) for c in PatternExtractor().extract(ch, inc_doc).output.claims]
    assert {"ROOT_CAUSE", "ACTION_ITEM"} <= {c.type for c in claims}


def test_normalise_name_and_stable_ids():
    assert normalise_name("The Payments team") == "payments"
    assert normalise_name("Brightline Payments Ltd") == "brightline payments"
    assert entity_id("SERVICE", "Ledger API") == entity_id("SERVICE", "Ledger API")
    assert entity_id("SERVICE", "Ledger API") != entity_id("TEAM", "Ledger API")


def test_resolution_merges_aliases_and_spelling_variants():
    exts = [
        extraction("a#0", "a", entities=[{"name": "Ledger API", "type": "SERVICE", "aliases": ["the Ledger service"]}]),
        extraction(
            "b#0",
            "b",
            entities=[{"name": "the Ledger service", "type": "SERVICE"}, {"name": "Payments", "type": "TEAM"}],
            relations=[{"source": "Payments", "target": "the Ledger service", "type": "OWNS"}],
        ),
        extraction("c#0", "c", entities=[{"name": "Brightline Payments", "type": "VENDOR"}]),
        extraction("d#0", "d", entities=[{"name": "Brightline Payment", "type": "VENDOR"}]),
    ]
    graph = resolve(exts, HashingEmbedder(), 0.88)
    names = sorted(e.name for e in graph.entities)
    assert names.count("Ledger API") == 1 and "the Ledger service" not in names
    assert len([n for n in names if n.startswith("Brightline")]) == 1
    rel = graph.relations[0]
    ledger = next(e for e in graph.entities if e.name == "Ledger API")
    assert rel.target_id == ledger.entity_id
    assert {m.chunk_id for m in graph.mentions if m.entity_id == ledger.entity_id} == {"a#0", "b#0"}


def test_resolution_never_merges_different_numbers_or_types():
    exts = [
        extraction(
            "a#0",
            "a",
            entities=[
                {"name": "INC-2041", "type": "INCIDENT"},
                {"name": "INC-2058", "type": "INCIDENT"},
                {"name": "Atlas", "type": "SERVICE"},
                {"name": "Atlas", "type": "PROJECT"},
            ],
        )
    ]
    graph = resolve(exts, HashingEmbedder(), 0.5)
    assert len(graph.entities) == 4


def test_relations_are_merged_by_endpoints_and_type():
    ents = [{"name": "Payments", "type": "TEAM"}, {"name": "Ledger API", "type": "SERVICE"}]
    rel = [{"source": "Payments", "target": "Ledger API", "type": "OWNS", "weight": 6}]
    graph = resolve(
        [extraction("a#0", "a", entities=ents, relations=rel), extraction("b#0", "b", entities=ents, relations=rel)]
    )
    assert len(graph.relations) == 1
    assert graph.relations[0].chunk_ids == ["a#0", "b#0"]


def _names_of(*entities: dict) -> list[str]:
    exts = [extraction(f"d{i}#0", f"d{i}", entities=[e]) for i, e in enumerate(entities)]
    return sorted(e.name for e in resolve(exts, HashingEmbedder(), 0.88).entities)


def test_a_form_without_a_number_does_not_join_two_numbers():
    fourteen = {"name": "Postgres 14", "type": "TECHNOLOGY", "aliases": ["Postgres"]}
    sixteen = {"name": "Postgres 16", "type": "TECHNOLOGY", "aliases": ["Postgres"]}
    plain = {"name": "Postgres", "type": "TECHNOLOGY"}
    assert _names_of(fourteen, sixteen, plain) == ["Postgres", "Postgres 14", "Postgres 16"]
    assert _names_of(fourteen, plain) == ["Postgres 14"]  # one owner of the alias: still merged


def test_names_that_differ_in_a_plus_or_sharp_stay_apart():
    languages = [{"name": n, "type": "TECHNOLOGY"} for n in ("C++", "C#", "C")]
    assert _names_of(*languages) == ["C", "C#", "C++"]


def test_the_name_of_an_entity_beats_the_alias_of_another():
    ents = [
        {"name": "Ledger API", "type": "SERVICE", "aliases": ["Payments"]},
        {"name": "Payments", "type": "TEAM"},
        {"name": "Dana Whitlock", "type": "PERSON"},
    ]
    rel = [{"source": "Dana Whitlock", "target": "Payments", "type": "LEADS", "description": "x"}]
    graph = resolve([extraction("a#0", "a", entities=ents, relations=rel)], HashingEmbedder(), 0.88)
    team = next(e for e in graph.entities if e.type == "TEAM")
    assert graph.relations[0].target_id == team.entity_id


def test_characters_no_store_can_hold_are_removed_from_a_reply():
    reply = '{"entities": [{"name": "Pay\\u0000ments\\ud800", "type": "TEAM"}]}'
    doc, chunk = _doc_and_chunk()
    ext = LLMExtractor(ScriptedModel(reply)).extract(chunk, doc)
    assert ext.output.entities[0].name == "Payments"


def test_overlong_text_does_not_break_the_pattern_extractor():
    long = "Very" + "long" * 400
    doc = make_document(f"---\nid: t\ntype: team\nentity: {long}\n---\n# T\n\n{long} leads the {long} team.\n")
    outputs = [PatternExtractor().extract(c, doc) for c in chunk_document(doc)]
    assert all(e.status == "ok" for e in outputs)
