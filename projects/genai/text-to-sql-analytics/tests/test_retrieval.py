# Tests for schema retrieval: RRF fusion, BM25, tokenizer, hashing embedder and
# context building.
#
# Author: Animesh Kumar Dubey

from sqlagent.embeddings import HashingEmbedder
from sqlagent.retrieval import MemorySchemaIndex, SchemaDoc, build_context, rrf_fuse
from sqlagent.retrieval.context import connect_tables
from sqlagent.retrieval.index import BM25
from sqlagent.text import estimate_tokens, normalize_question, tokenize


def test_rrf_rewards_agreement_between_rankers():
    docs = {i: SchemaDoc(i, "table", i, i) for i in "abc"}
    hits = rrf_fuse(["a", "b", "c"], ["b", "c", "a"], docs, k=3)
    assert hits[0].doc.doc_id == "b"
    assert hits[0].keyword_rank == 2 and hits[0].vector_rank == 1


def test_bm25_prefers_documents_with_rare_terms():
    bm = BM25(["net revenue by store", "return reason damaged", "store region"])
    scores = bm.scores("damaged returns")
    assert scores.index(max(scores)) == 1


def test_tokenizer_stems_and_drops_stopwords():
    assert tokenize("What were the returns by stores?") == tokenize("returned store")
    assert normalize_question("  Net   Revenue ") == normalize_question("net revenue")
    assert estimate_tokens("net revenue by store region") < estimate_tokens("net revenue by store region " * 10)


def test_hashing_embedder_is_normalised_and_deterministic():
    e = HashingEmbedder(64)
    a, b = e.embed(["net revenue by region", "net revenue by region"])
    assert a == b and abs(sum(v * v for v in a) - 1.0) < 1e-6


def test_runtime_index_counts(runtime):
    counts = runtime.index.counts()
    assert counts["table"] == 8 and counts["example"] >= 60 and counts["metric"] >= 10


def test_search_finds_the_relevant_table(runtime):
    vector = runtime.embedder.embed(["return reasons for damaged products"])[0]
    hits = runtime.index.search("return reasons for damaged products", vector, 10)
    tables = {t for h in hits for t in h.doc.tables}
    assert "returns" in tables


def test_context_connects_tables_through_joins(runtime):
    assert set(connect_tables(runtime.layer, ["customers", "products"])) >= {"orders", "order_items"}
    ctx = runtime.agent.context("Net revenue by customer segment in 2024")
    assert {"customers", "orders", "order_items"} <= set(ctx.tables)
    assert "net_revenue" in ctx.metrics
    assert "customers.segment" in ctx.prompt or "segment" in ctx.prompt
    assert ctx.tokens <= runtime.settings.context_token_budget


def test_context_shrinks_to_the_budget(runtime):
    question = "Net revenue by customer segment and product category and store region in 2024"
    vector = runtime.embedder.embed([question])[0]
    hits = runtime.index.search(question, vector, 24)
    tight = build_context(question, hits, runtime.layer, token_budget=350, values=runtime.values)
    loose = build_context(question, hits, runtime.layer, token_budget=5000, values=runtime.values)
    assert tight.shrink_steps and not loose.shrink_steps
    assert tight.tokens < loose.tokens


def test_memory_index_add_and_replace():
    index = MemorySchemaIndex()
    e = HashingEmbedder(32)
    docs = [SchemaDoc("table:a", "table", "a", "alpha table", ("a",))]
    index.replace(docs, e.embed([d.text for d in docs]), "hashing")
    index.add([SchemaDoc("example:x", "example", "x", "alpha example", ("a",))], e.embed(["alpha example"]))
    assert index.counts() == {"table": 1, "example": 1}
