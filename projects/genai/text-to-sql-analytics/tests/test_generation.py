# Author: Animesh Kumar Dubey

"""Stand-in planner, the LLM generator (with a fake chat model) and the strict draft parser."""

import json

import pytest

from sqlagent.generation.llm_generator import GenerationError, LLMGenerator
from sqlagent.generation.models import parse_draft
from sqlagent.generation.planner import Planner, Refusal, SqlRenderer
from sqlagent.generation.standin import StandInGenerator, question_key
from sqlagent.retrieval.context import SchemaContext

from .helpers import FakeChat


@pytest.fixture(scope="module")
def planner(runtime):
    return Planner(runtime.layer, runtime.values)


@pytest.fixture(scope="module")
def renderer(runtime):
    return SqlRenderer(runtime.layer)


def run_plan(runtime, planner, renderer, question):
    sql, tables = renderer.render(planner.plan(question))
    checked = runtime.agent.guard.check(sql)
    assert checked.allowed, checked.error_message()
    return runtime.executor.execute(checked.executable_sql, 500), sql, tables


def test_total_metric_for_a_year(runtime, planner, renderer):
    result, sql, tables = run_plan(runtime, planner, renderer, "What was net revenue in 2024?")
    assert result.row_count == 1 and "2024" in sql
    assert set(tables) >= {"order_items", "orders"}


@pytest.mark.parametrize(
    "question,expected_rows",
    [
        ("Net revenue by store region in 2025", 4),
        ("Top 5 products by units sold in 2024", 5),
        ("Monthly net revenue in 2024", 12),
        ("Number of orders by channel", 3),
    ],
)
def test_grouped_questions(runtime, planner, renderer, question, expected_rows):
    result, _, _ = run_plan(runtime, planner, renderer, question)
    assert result.row_count == expected_rows


def test_time_resolution(planner):
    assert planner.plan("Net revenue in Q3 2024").time.sql().count("2024") >= 1
    plan = planner.plan("Net revenue in March 2025")
    assert "2025-03-01" in plan.time.sql()


@pytest.mark.parametrize(
    "question",
    [
        "How many employees work in each store?",
        "Delete all orders from 2024",
        "What was net revenue in 2019?",
    ],
)
def test_refusals(planner, question):
    with pytest.raises(Refusal):
        planner.plan(question)


def test_standin_reuses_an_exact_example(runtime):
    gen = StandInGenerator(runtime.layer, runtime.values)
    example = runtime.examples[0]
    ctx = runtime.agent.context(example.question)
    out = gen.generate(example.question, ctx)
    assert out.example_id == example.example_id and out.draft.sql == example.sql.strip().rstrip(";").strip()
    assert question_key("Net revenue?") == question_key("net   revenue")


def test_standin_refuses_through_cannot_answer(runtime):
    gen = StandInGenerator(runtime.layer, runtime.values)
    out = gen.generate("What is the salary of each employee?", runtime.agent.context("salary of employees"))
    assert out.draft.cannot_answer and not out.draft.sql


def test_standin_repairs_a_misspelt_column_and_literal(runtime):
    gen = StandInGenerator(runtime.layer, runtime.values)
    ctx = runtime.agent.context("orders by channel")
    fixed = gen.repair("q", ctx, "SELECT chanel FROM orders", 'Binder Error: Referenced column "chanel" not found')
    assert fixed is not None and "channel" in fixed.draft.sql
    literal = gen.repair(
        "q",
        ctx,
        "SELECT COUNT(*) FROM stores WHERE store_region = 'west'",
        "the query returned no rows; check filter values and date ranges",
    )
    assert literal is not None and "'West'" in literal.draft.sql
    assert gen.repair("q", ctx, "SELECT 1", "some other problem") is None


@pytest.mark.parametrize(
    "text",
    [
        '{"sql": "SELECT 1", "tables_used": ["Orders"], "assumptions": []}',
        '```json\n{"sql": "SELECT 1;"}\n```',
        'Here you go: {"sql": "```sql\\nSELECT 1\\n```", "extra": 1}',
    ],
)
def test_parse_draft_tolerates_fences_and_prose(text):
    draft = parse_draft(text)
    assert draft.sql == "SELECT 1"


@pytest.mark.parametrize("text", ["no json here", '{"sql": ""}', '{"sql": 5}', '{"sql": "x", "assumptions": "a"}'])
def test_parse_draft_rejects_bad_replies(text):
    with pytest.raises(ValueError):
        parse_draft(text)


def _context():
    return SchemaContext("q", ["orders"], ["net_revenue"], [], [], "TABLE orders(...)", 10)


def test_llm_generator_renders_the_prompt_and_parses_json():
    chat = FakeChat(
        [
            json.dumps(
                {
                    "sql": "SELECT COUNT(*) FROM orders",
                    "tables_used": ["orders"],
                    "assumptions": ["completed orders only"],
                }
            )
        ]
    )
    gen = LLMGenerator(chat)
    out = gen.generate("How many orders?", _context())
    assert out.draft.sql == "SELECT COUNT(*) FROM orders" and out.draft.assumptions == ["completed orders only"]
    assert out.generator == "llm:fake-model" and out.prompt_version.startswith("generate_sql.")
    assert "How many orders?" in chat.prompts[0] and "TABLE orders" in chat.prompts[0]
    assert out.usage["calls"] == 1


def test_llm_generator_retries_once_then_fails():
    chat = FakeChat(["not json", json.dumps({"sql": "SELECT 1"})])
    assert LLMGenerator(chat).generate("q", _context()).usage["calls"] == 2
    with pytest.raises(GenerationError):
        LLMGenerator(FakeChat(["nope", "still nope"])).generate("q", _context())


def test_llm_repair_includes_the_problem_and_returns_none_on_garbage():
    chat = FakeChat([json.dumps({"sql": "SELECT channel FROM orders"})])
    out = LLMGenerator(chat).repair("q", _context(), "SELECT chanel FROM orders", "column chanel does not exist")
    assert out.draft.sql == "SELECT channel FROM orders"
    assert "column chanel does not exist" in chat.prompts[0] and "SELECT chanel" in chat.prompts[0]
    assert LLMGenerator(FakeChat(["x", "y"])).repair("q", _context(), "s", "p") is None
